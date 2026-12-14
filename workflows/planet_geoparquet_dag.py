"""
Planet GeoParquet DAG - Build planet-scale GeoParquet from OSM PBF.

Uses ohsome-planet for contribution extraction and DuckDB for spatial
processing, validation, and output compression.

Schedule: Triggered by openplanetdata-osm-planet-pbf Asset
Produces Asset: openplanetdata-osm-planet-geoparquet
"""

import os
import shutil
import sys
from datetime import timedelta
from pathlib import Path

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Asset, task
from docker.types import Mount
from elaunira.airflow.providers.r2index.operators import DownloadItem, UploadItem
from elaunira.r2index.storage import R2TransferConfig
from openplanetdata.airflow.defaults import (
    DOCKER_MOUNT,
    OPENPLANETDATA_IMAGE,
    OPENPLANETDATA_SHARED_DIR,
    OPENPLANETDATA_WORK_DIR,
    R2_BUCKET,
    R2INDEX_CONNECTION_ID,
    SHARED_PLANET_OSM_PARQUET_PATH,
    SHARED_PLANET_OSM_PBF_PATH,
)

# Bundle root on sys.path so workflows.utils resolves at parse time
_BUNDLE_ROOT = str(Path(__file__).resolve().parent.parent)
if _BUNDLE_ROOT not in sys.path:
    sys.path.insert(0, _BUNDLE_ROOT)

from workflows.utils.geoparquet_layout import (  # noqa: E402
    ROW_GROUP_SIZE,
    ROW_GROUP_SIZE_BYTES,
    SPATIAL_ORDER,
)
from workflows.utils.versions import DUCKDB_VERSION  # noqa: E402

OHSOME_PLANET_VERSION = "1.3.1"
WORK_DIR = f"{OPENPLANETDATA_WORK_DIR}/osm/geoparquet"
OHSOME_DIR = f"{WORK_DIR}/ohsome-output"
PARQUET_PATH = f"{WORK_DIR}/planet-latest.osm.parquet"

# Shared memory-budget pool for the cortex edge host (1 slot = 1 GiB). Every
# task reserves the memory cap of the containers it runs, so Airflow never
# starts tasks whose combined caps exceed the host.
CORTEX_POOL = "cortex"
# Absolute weight between Ipregistry (1,000,000) and the OSM subsets DAGs (1):
# planet tasks yield the next free memory to Ipregistry and take it ahead of
# subset batches.
PLANET_PRIORITY_WEIGHT = 1000
# Cap for the 84 GiB ohsome JVM and the 65 GB DuckDB sessions: DuckDB's
# memory_limit does not cover every allocation, so leave headroom above it.
HEAVY_MEM_LIMIT_GIB = 100

PBF_ASSET = Asset(
    name="openplanetdata-osm-planet-pbf",
    uri=f"s3://{R2_BUCKET}/osm/planet/pbf/v1/planet-latest.osm.pbf",
)
GEOPARQUET_ASSET = Asset(
    name="openplanetdata-osm-planet-geoparquet",
    uri=f"s3://{R2_BUCKET}/osm/planet/geoparquet/v1/planet-latest.osm.parquet",
)
GEOPARQUET_SHARED_ASSET = Asset(
    name="openplanetdata-osm-planet-geoparquet-shared",
    uri=f"file://{SHARED_PLANET_OSM_PARQUET_PATH}",
)

with DAG(
    dag_display_name="OpenPlanetData OSM Planet GeoParquet",
    dag_id="openplanetdata_osm_geoparquet",
    default_args={
        "execution_timeout": timedelta(hours=6),
        "executor": "airflow.providers.edge3.executors.EdgeExecutor",
        "owner": "openplanetdata",
        "pool": CORTEX_POOL,
        "pool_slots": 1,
        "priority_weight": PLANET_PRIORITY_WEIGHT,
        "queue": "cortex",
        "retries": 0,
        "weight_rule": "absolute",
    },
    description="Build planet GeoParquet from OSM PBF using ohsome-planet and DuckDB",
    doc_md=__doc__,
    max_active_runs=1,
    schedule=PBF_ASSET,
    tags=["geoparquet", "openplanetdata", "osm", "planet"],
) as dag:

    @task.r2index_download(
        task_display_name="Download Planet PBF",
        bucket=R2_BUCKET,
        pool_slots=4,
        r2index_conn_id=R2INDEX_CONNECTION_ID,
        transfer_config=R2TransferConfig(max_concurrency=64, multipart_chunksize=32 * 1024 * 1024),
    )
    def download_planet_pbf() -> DownloadItem:
        """Download planet PBF from R2."""
        return DownloadItem(
            destination=SHARED_PLANET_OSM_PBF_PATH,
            overwrite=False,
            source_filename="planet-latest.osm.pbf",
            source_path="osm/planet/pbf",
            source_version="v1",
            verify_checksum=False,
        )

    @task(task_display_name="Prepare Work Directory")
    def prepare_work_dir() -> None:
        # Pre-create WORK_DIR as the airflow user. The next task (build_contributions)
        # runs as root in eclipse-temurin and would otherwise own WORK_DIR, blocking
        # the later airflow-user task from creating .duckdb-temp inside it.
        os.makedirs(WORK_DIR, exist_ok=True)

    build_contributions = DockerOperator(
        task_id="build_contributions",
        task_display_name="Build Ohsome Contributions",
        image="eclipse-temurin:25-jdk",
        command=f"""bash -c '
            set -euo pipefail

            apt-get update -qq && apt-get install -y -qq git > /dev/null 2>&1

            mkdir -p {WORK_DIR}

            # Clone and build ohsome-planet at a pinned release tag
            OHSOME_SRC="{WORK_DIR}/ohsome-planet"
            rm -rf "$OHSOME_SRC"
            git clone --depth 1 --branch {OHSOME_PLANET_VERSION} --recurse-submodules \
                https://github.com/GIScience/ohsome-planet.git "$OHSOME_SRC"
            cd "$OHSOME_SRC"
            ./mvnw -q clean package -DskipTests
            JAR_PATH="$OHSOME_SRC/ohsome-planet-cli/target/ohsome-planet.jar"

            rm -rf {OHSOME_DIR}
            echo "Building ohsome contributions..."
            time java -Xms84g -Xmx84g -XX:+UseCompactObjectHeaders -jar "$JAR_PATH" \
                contributions --pbf {SHARED_PLANET_OSM_PBF_PATH} --data {OHSOME_DIR}

            echo "Contributions build complete"
            ls -lh {OHSOME_DIR}/contributions/
        '""",
        force_pull=True,
        mem_limit=f"{HEAVY_MEM_LIMIT_GIB}g",
        mounts=[Mount(**DOCKER_MOUNT)],
        mount_tmp_dir=False,
        auto_remove="success",
        pool_slots=HEAVY_MEM_LIMIT_GIB,
    )

    INSTALL_DUCKDB = f"""
ARCH=$(uname -m)
case "$ARCH" in
    x86_64)  DUCKDB_ARCH="linux-amd64" ;;
    aarch64) DUCKDB_ARCH="linux-arm64" ;;
    *) echo "Unsupported architecture: $ARCH"; exit 1 ;;
esac

echo "Installing DuckDB {DUCKDB_VERSION} ($DUCKDB_ARCH)"
wget -q "https://github.com/duckdb/duckdb/releases/download/{DUCKDB_VERSION}/duckdb-cli-${{DUCKDB_ARCH}}.tar.gz" \
    -O /tmp/duckdb.tar.gz
tar -xzf /tmp/duckdb.tar.gz -C /tmp && chmod +x /tmp/duckdb
"""

    validate_contributions = DockerOperator(
        task_id="validate_contributions",
        task_display_name="Validate Contributions",
        image=OPENPLANETDATA_IMAGE,
        command=["bash", "-c", f"""set -euo pipefail

{INSTALL_DUCKDB}

# Validate parquet files (full scan to detect ZSTD corruption)
echo "Validating parquet files..."
if /tmp/duckdb -c "SELECT COUNT(*) FROM '{OHSOME_DIR}/contributions/*.parquet'" 2>&1; then
    echo "All parquet files validated successfully"
else
    echo "Parquet validation failed, removing corrupted output"
    rm -rf {OHSOME_DIR}
    exit 1
fi
"""],
        force_pull=True,
        # No DuckDB memory_limit here: DuckDB sizes itself from this cap.
        mem_limit="64g",
        mounts=[Mount(**DOCKER_MOUNT)],
        mount_tmp_dir=False,
        auto_remove="success",
        pool_slots=64,
    )

    build_geoparquet = DockerOperator(
        task_id="build_geoparquet",
        task_display_name="Build GeoParquet with DuckDB",
        execution_timeout=timedelta(hours=12),
        image=OPENPLANETDATA_IMAGE,
        command=["bash", "-c", f"""set -euo pipefail

{INSTALL_DUCKDB}

# Process with DuckDB spatial extension
DUCKDB_TEMP_DIR="{WORK_DIR}/.duckdb-temp"
mkdir -p "$DUCKDB_TEMP_DIR"

# Remove any output left by a previous run so a failure here can never
# let the upload task publish a stale file
rm -f "{PARQUET_PATH}" "{PARQUET_PATH}.tmp"

cat /proc/meminfo | head -3 || true
echo "Input parquet files:"
ls -lh {OHSOME_DIR}/contributions/*.parquet | head -5 || true
echo "..."
ls {OHSOME_DIR}/contributions/*.parquet | wc -l || true
echo " parquet file(s) total"
echo "Starting DuckDB processing..."

set +e
/tmp/duckdb -c "
    INSTALL 'spatial'; LOAD 'spatial';
    SET temp_directory='$DUCKDB_TEMP_DIR';
    SET memory_limit='65GB';
    SET preserve_insertion_order=false;

    COPY (
        SELECT
            osm_type::ENUM ('node', 'way', 'relation') AS osm_type,
            osm_id,
            tags,
            bbox,
            CASE
                WHEN osm_type = 'relation'
                     AND ST_NPoints(geometry) = 5
                     AND ST_Equals(geometry, ST_Envelope(geometry))
                     AND members IS NOT NULL
                THEN ST_Collect(list_transform(
                    list_filter(members, lambda m: m.geometry IS NOT NULL),
                    lambda m: ST_GeomFromWKB(m.geometry)
                ))
                ELSE geometry
            END AS geometry
        FROM '{OHSOME_DIR}/contributions/*.parquet'
        WHERE status = 'latest'
        ORDER BY {SPATIAL_ORDER}
    ) TO '{PARQUET_PATH}.tmp' (
        FORMAT PARQUET,
        CODEC 'zstd',
        COMPRESSION_LEVEL 6,
        PARQUET_VERSION v2,
        ROW_GROUP_SIZE {ROW_GROUP_SIZE},
        ROW_GROUP_SIZE_BYTES '{ROW_GROUP_SIZE_BYTES}'
    );
"
DUCKDB_EXIT=$?
set -e

if [ $DUCKDB_EXIT -ne 0 ]; then
    echo "DuckDB failed with exit code $DUCKDB_EXIT"
    if [ $DUCKDB_EXIT -eq 137 ]; then
        echo "Exit code 137 indicates the process was killed (likely OOM)"
    fi
    cat /proc/meminfo | head -3 || true
    exit $DUCKDB_EXIT
fi

rm -rf "$DUCKDB_TEMP_DIR"
mv "{PARQUET_PATH}.tmp" "{PARQUET_PATH}"
echo "GeoParquet processing complete"
ls -lh {PARQUET_PATH}
"""],
        force_pull=True,
        mem_limit=f"{HEAVY_MEM_LIMIT_GIB}g",
        mounts=[Mount(**DOCKER_MOUNT)],
        mount_tmp_dir=False,
        auto_remove="success",
        pool_slots=HEAVY_MEM_LIMIT_GIB,
    )

    validate_geoparquet = DockerOperator(
        task_id="validate_geoparquet",
        task_display_name="Validate GeoParquet",
        image=OPENPLANETDATA_IMAGE,
        command=["bash", "-c", f"""set -euo pipefail

{INSTALL_DUCKDB}

DUCKDB_TEMP_DIR="{WORK_DIR}/.duckdb-temp-validate"
mkdir -p "$DUCKDB_TEMP_DIR"

echo "Checking (osm_type, osm_id) uniqueness..."
DUPLICATE_ROWS=$(/tmp/duckdb -csv -noheader -c "
    SET temp_directory='$DUCKDB_TEMP_DIR';
    SET memory_limit='65GB';
    SELECT count(*) - count(DISTINCT (osm_type, osm_id)) FROM '{PARQUET_PATH}';
")
rm -rf "$DUCKDB_TEMP_DIR"

if [ "$DUPLICATE_ROWS" != "0" ]; then
    echo "Found $DUPLICATE_ROWS rows with duplicate (osm_type, osm_id), refusing to publish"
    exit 1
fi
echo "All (osm_type, osm_id) pairs are unique"
"""],
        force_pull=True,
        mem_limit=f"{HEAVY_MEM_LIMIT_GIB}g",
        mounts=[Mount(**DOCKER_MOUNT)],
        mount_tmp_dir=False,
        auto_remove="success",
        pool_slots=HEAVY_MEM_LIMIT_GIB,
    )

    @task.r2index_upload(
        task_display_name="Upload GeoParquet to R2",
        bucket=R2_BUCKET,
        outlets=[GEOPARQUET_ASSET],
        pool_slots=4,
        r2index_conn_id=R2INDEX_CONNECTION_ID,
    )
    def upload_geoparquet() -> list[UploadItem]:
        """Upload planet GeoParquet to R2."""
        return [UploadItem(
            category="openstreetmap",
            name="Planet",
            subcategory="planet",
            destination_filename="planet-latest.osm.parquet",
            destination_path="osm/planet/geoparquet",
            destination_version="v1",
            entity="planet-geoparquet",
            extension="parquet",
            media_type="application/vnd.apache.parquet",
            source=PARQUET_PATH,
            tags=["aggregate", "geoparquet", "openstreetmap"],
        )]

    @task(task_display_name="Copy to Shared Directory", outlets=[GEOPARQUET_SHARED_ASSET])
    def copy_to_shared() -> None:
        """Copy planet GeoParquet to shared directory atomically for use by other DAGs."""
        os.makedirs(OPENPLANETDATA_SHARED_DIR, exist_ok=True)
        tmp_path = f"{SHARED_PLANET_OSM_PARQUET_PATH}.tmp"
        try:
            shutil.copy2(PARQUET_PATH, tmp_path)
            os.rename(tmp_path, SHARED_PLANET_OSM_PARQUET_PATH)
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

    @task(task_id="osm_geoparquet_done", task_display_name="Done")
    def done() -> None:
        """No-op gate task to propagate upstream failures to DAG run state."""

    # Must run as root: the image defaults to USER airflow, but the ohsome
    # output is root-owned (written by eclipse-temurin running as root)
    cleanup = DockerOperator(
        task_id="osm_geoparquet_cleanup",
        task_display_name="Cleanup",
        trigger_rule="all_done",
        image=OPENPLANETDATA_IMAGE,
        user="root",
        command=["bash", "-c", f"rm -rf {WORK_DIR}"],
        mem_limit="2g",
        mounts=[Mount(**DOCKER_MOUNT)],
        mount_tmp_dir=False,
        auto_remove="success",
        pool_slots=2,
    )

    # Task flow
    download_result = download_planet_pbf()
    download_result >> prepare_work_dir() >> build_contributions >> validate_contributions >> build_geoparquet >> validate_geoparquet

    upload_result = upload_geoparquet()
    validate_geoparquet >> upload_result
    copy_result = copy_to_shared()
    upload_result >> copy_result
    copy_result >> done()
    copy_result >> cleanup
