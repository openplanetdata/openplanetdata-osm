"""Shared helpers for the OSM subset DAGs (continents, countries, regions).

Every subset is produced with the same four-step pipeline against snapshots of
the daily planet artifacts:

1. PBF        gol query <planet.gol> --area <boundary> -f pbf followed by an
              osmium complete_ways post-filter, or direct osmium extraction
              from <planet.osm.pbf> for planet-scale areas
2. GOL v2     gol build from the subset PBF
3. GOB        gol save from the subset GOL
4. GeoParquet DuckDB COPY from the planet GeoParquet (bbox prefilter for
              row-group pruning + ST_Intersects with the boundary)

Boundary polygons come from the openplanetdata-boundaries planet aggregates and
are pre-simplified (0.005 deg) per input geometry, then unioned, buffered
(0.02 deg) and simplified (0.01 deg) once per run: the raw coastline-clipped
boundaries have millions of vertices (europe is a ~620 MB GeoJSON), which
would cripple both gol's and DuckDB's point-in-polygon tests - and buffering
them at full resolution exhausts GEOS memory (a full-res europe buffer got
OOM-killed along with the edge worker). Pre-simplification error (0.005) plus
final simplification error (0.01) stays below the 0.02 buffer, so the result
remains a superset of the land boundary: nearshore objects are retained,
deep-offshore objects are excluded (land-extract semantics).
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
from typing import Any

from openplanetdata.airflow.defaults import (
    DOCKER_MOUNT,
    GDAL_FULL_IMAGE,
    OPENPLANETDATA_IMAGE,
    R2_BUCKET,
)

from workflows.utils.geoparquet_layout import ROW_GROUP_SIZE, ROW_GROUP_SIZE_BYTES
from workflows.utils.versions import DUCKDB_VERSION  # noqa: F401 (re-exported to the subset DAGs)

BOUNDARY_BUFFER_DEG = 0.02
BOUNDARY_SIMPLIFY_DEG = 0.01
BOUNDARY_PRESIMPLIFY_DEG = 0.005

# Hard cap for the boundary-prep GDAL container: a runaway ST_Buffer must die
# alone instead of triggering the host OOM killer (which also takes down the
# Airflow edge worker and loses the task logs). Callers preparing many small
# boundaries in parallel (regions) pass a lower cap so that workers x cap fits
# the task's cortex pool reservation.
BOUNDARY_PREP_MEM_LIMIT = "64g"

# Same protection for the gol containers: gol 2.3's PBF exporter buffers the
# whole result set in memory (a europe extract reached ~120 GiB RSS on the
# 124 GiB host and the global OOM killer took out neighboring pods and the
# edge worker three runs in a row).
GOL_MEM_LIMIT = "100g"

# osmium's complete_ways extractor uses compact ID bitsets and two input passes,
# but keep a generous hard cap so regressions cannot take down the edge worker.
OSMIUM_MEM_LIMIT = "32g"
OSMIUM_IMAGE = "docker.io/iboates/osmium:1.19.0"

# DuckDB's allocator limit does not include every allocation or filesystem
# cache page charged to the container. Keep both an internal working-memory
# limit and a larger cgroup cap, and leave CPU capacity for the edge worker's
# heartbeat and the host control plane. These three values are the envelope of
# the whole GeoParquet phase: extractions running side by side share it (see
# run_parquet_batch), so the phase never uses more than one container did.
PARQUET_CONTAINER_MEM_GIB = 64
PARQUET_DUCKDB_MEMORY_GIB = 32
PARQUET_DUCKDB_THREADS = 24

# Printed on stderr by shell containers so run_in_container can report how much
# memory a step really used (the caps above are sized from such measurements).
PEAK_MEMORY_MARKER = "__peak_memory_bytes__="

# Cap for containers whose callers pass no explicit limit (DuckDB install,
# small verification queries). Nothing on the shared cortex host may run
# uncapped: the cortex pool reserves memory by container cap.
DEFAULT_MEM_LIMIT = "8g"

# A PBF smaller than this holds only a header: the boundary matched nothing.
EMPTY_PBF_THRESHOLD_BYTES = 1024

SUBSET_FORMATS = [
    # (format key, file suffix, R2 subfolder, R2 version, media type, tags)
    ("pbf", "osm.pbf", "pbf", "v1", "application/x-protobuf", ["openstreetmap", "pbf"]),
    ("geoparquet", "osm.parquet", "geoparquet", "v1", "application/vnd.apache.parquet", ["geoparquet", "openstreetmap"]),
    ("gol", "osm.gol", "gol", "v2", "application/octet-stream", ["geodesk", "gol", "openstreetmap"]),
    ("gob", "osm.gob", "gob", "v1", "application/octet-stream", ["geodesk", "gob", "gol", "openstreetmap"]),
]

INSTALL_DUCKDB_TEMPLATE = """
ARCH=$(uname -m)
case "$ARCH" in
    x86_64)  DUCKDB_ARCH="linux-amd64" ;;
    aarch64) DUCKDB_ARCH="linux-arm64" ;;
    *) echo "Unsupported architecture: $ARCH"; exit 1 ;;
esac

echo "Installing DuckDB {duckdb_version} ($DUCKDB_ARCH)"
wget -q "https://github.com/duckdb/duckdb/releases/download/{duckdb_version}/duckdb-cli-${{DUCKDB_ARCH}}.tar.gz" \
    -O {work_dir}/duckdb.tar.gz
tar -xzf {work_dir}/duckdb.tar.gz -C {work_dir} && chmod +x {work_dir}/duckdb
rm -f {work_dir}/duckdb.tar.gz
"""


_PULLED_IMAGES: set[str] = set()


def _marker_matches(path: str, expected: str) -> bool:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return fh.read().strip() == expected
    except FileNotFoundError:
        return False


def run_in_container(
    cmd: str | list[str],
    image: str = OPENPLANETDATA_IMAGE,
    env: dict | None = None,
    stdout_only: bool = False,
    mem_limit: str = DEFAULT_MEM_LIMIT,
    shell: bool = True,
    label: str | None = None,
) -> bytes:
    """Run a command in a Docker container with the /data mount.

    Thread-safe (Docker SDK). The image is pulled once per process (mirroring
    DockerOperator's force_pull). The container is started detached and force-
    removed in a finally block, so an exception raised in the calling thread
    (task kill, timeout) kills the container instead of orphaning it. The
    container gets oom_score_adj=1000 so that if the host still runs out of
    memory, the kernel kills these containers before Ipregistry JVMs or the
    edge worker. Raises
    docker.errors.ContainerError on non-zero exit. By default cmd runs through
    bash; set shell=False for images that expose their CLI as the entrypoint.
    Returns the stdout logs (plus stderr unless stdout_only).

    With a label, a shell container also reports its peak memory (cgroup v2
    memory.peak) as "{label} peak memory: X GiB (cap Y)", including when the
    command fails, e.g. after hitting the cap.
    """
    import docker
    from docker.errors import ContainerError
    from docker.types import Mount

    from openplanetdata.airflow.operators.gol import DOCKER_USER

    client = docker.from_env()
    if image not in _PULLED_IMAGES:
        client.images.pull(image)
        _PULLED_IMAGES.add(image)

    if shell:
        if not isinstance(cmd, str):
            raise TypeError("shell commands must be strings")
        if label is not None:
            # An EXIT trap reports on every way out (failure, exit, set -e)
            # and leaves the command's exit status untouched.
            report = f'echo "{PEAK_MEMORY_MARKER}$(cat /sys/fs/cgroup/memory.peak 2>/dev/null)" >&2'
            cmd = f"trap {shlex.quote(report)} EXIT\n{cmd}"
        container_command: str | list[str] = f"bash -c {shlex.quote(cmd)}"
    else:
        container_command = cmd

    container = client.containers.run(
        image=image,
        command=container_command,
        detach=True,
        environment=env or {},
        mem_limit=mem_limit,
        mounts=[Mount(**DOCKER_MOUNT)],
        oom_score_adj=1000,
        user=DOCKER_USER,
    )
    try:
        status = container.wait()["StatusCode"]
        if label is not None and shell:
            _report_peak_memory(container, label, mem_limit)
        if status != 0:
            output = container.logs(stdout=True, stderr=True)
            raise ContainerError(container, status, cmd, image, output)
        return container.logs(stdout=True, stderr=not stdout_only)
    finally:
        container.remove(force=True)


def _report_peak_memory(container: Any, label: str, mem_limit: str) -> None:
    """Print the peak memory a finished shell container reported on stderr.

    Best effort: a missing marker (cgroup v1 host, shell killed) or an
    unreadable log must never fail the step being measured.
    """
    try:
        stderr = container.logs(stdout=False, stderr=True).decode(errors="replace")
        for line in reversed(stderr.splitlines()):
            if line.startswith(PEAK_MEMORY_MARKER):
                peak_gib = int(line[len(PEAK_MEMORY_MARKER):]) / 2**30
                print(f"{label} peak memory: {peak_gib:.1f} GiB (cap {mem_limit})")
                return
    except Exception:
        pass


def _geometry_bbox(geometry: dict) -> tuple[float, float, float, float]:
    """Compute (minx, miny, maxx, maxy) of a GeoJSON geometry."""
    minx = miny = float("inf")
    maxx = maxy = float("-inf")

    def visit(coords: Any) -> None:
        nonlocal minx, miny, maxx, maxy
        if isinstance(coords[0], (int, float)):
            x, y = coords[0], coords[1]
            minx, miny = min(minx, x), min(miny, y)
            maxx, maxy = max(maxx, x), max(maxy, y)
        else:
            for part in coords:
                visit(part)

    visit(geometry["coordinates"])
    return minx, miny, maxx, maxy


def _clamp_geometry_to_world(geometry: dict) -> dict:
    """Clamp GeoJSON positions to osmium's valid longitude/latitude range.

    Buffered boundaries that touch the antimeridian or a pole can extend up to
    BOUNDARY_BUFFER_DEG beyond the world envelope. No valid OSM location can
    occupy that overflow, so clamping it does not change extract membership.
    """
    def clamp(coords: list) -> list:
        if isinstance(coords[0], (int, float)):
            return [
                max(-180.0, min(180.0, coords[0])),
                max(-90.0, min(90.0, coords[1])),
                *coords[2:],
            ]
        return [clamp(part) for part in coords]

    return {**geometry, "coordinates": clamp(geometry["coordinates"])}


def split_boundary_aggregate(aggregate_path: str, code_property: str, boundaries_dir: str) -> list[str]:
    """Split a planet boundary aggregate into per-code raw GeoJSON files.

    Writes {boundaries_dir}/{code}.raw.geojson with layer name "boundary" (used
    by the simplify SQL). Returns the sorted list of codes found.
    """
    os.makedirs(boundaries_dir, exist_ok=True)
    with open(aggregate_path, "r", encoding="utf-8") as fh:
        data = json.load(fh)

    features_by_code: dict[str, list] = {}
    for feature in data.get("features", []):
        code = (feature.get("properties") or {}).get(code_property)
        if code and feature.get("geometry"):
            features_by_code.setdefault(code, []).append(feature)

    for code, features in features_by_code.items():
        with open(f"{boundaries_dir}/{code}.raw.geojson", "w", encoding="utf-8") as fh:
            json.dump({"type": "FeatureCollection", "name": "boundary", "features": features}, fh)

    return sorted(features_by_code.keys())


def prepare_boundary(code: str, boundaries_dir: str, mem_limit: str = BOUNDARY_PREP_MEM_LIMIT) -> str | None:
    """Buffer + simplify one raw boundary and write its metadata sidecar.

    Produces {code}.prepared.geojson (single unioned feature) and {code}.meta.json
    (bbox + geometry). Thread-safe. Returns the code on failure, None on success.
    """
    raw_path = f"{boundaries_dir}/{code}.raw.geojson"
    prepared_path = f"{boundaries_dir}/{code}.prepared.geojson"
    meta_path = f"{boundaries_dir}/{code}.meta.json"

    if os.path.exists(meta_path):
        return None

    try:
        # Pre-simplify each input geometry BEFORE union/buffer: buffering the
        # full-resolution coastline is what exhausts memory, not the union.
        # Plain ST_Simplify (Douglas-Peucker), not ST_SimplifyPreserveTopology:
        # the topology-preserving variant needs >1h of CPU on the ~25M-vertex
        # europe boundary while DP takes seconds. DP may self-intersect, so
        # ST_Buffer(.., 0) repairs each geometry before the union.
        sql = (
            f"SELECT ST_SimplifyPreserveTopology(ST_Buffer(ST_Union("
            f"ST_Buffer(ST_Simplify(geometry, {BOUNDARY_PRESIMPLIFY_DEG}), 0)), "
            f"{BOUNDARY_BUFFER_DEG}), {BOUNDARY_SIMPLIFY_DEG}) AS geometry FROM boundary"
        )
        args = shlex.join([
            "ogr2ogr", "-f", "GeoJSON", prepared_path, raw_path,
            "-dialect", "sqlite", "-sql", sql,
        ])
        run_in_container(args, image=GDAL_FULL_IMAGE, env={"OGR_GEOJSON_MAX_OBJ_SIZE": "0"},
                         mem_limit=mem_limit)

        with open(prepared_path, "r", encoding="utf-8") as fh:
            prepared = json.load(fh)
        features = prepared.get("features") or []
        geometry = features[0].get("geometry") if features else None
        if geometry is None:
            print(f"[{code}] Boundary simplification produced no geometry, skipping")
            return code
        geometry = _clamp_geometry_to_world(geometry)

        # gol's --area parser only accepts a bare GeoJSON geometry object; a
        # Feature/FeatureCollection wrapper fails with "area: Expected string".
        tmp_path = f"{prepared_path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(geometry, fh)
        os.rename(tmp_path, prepared_path)

        minx, miny, maxx, maxy = _geometry_bbox(geometry)
        with open(meta_path, "w", encoding="utf-8") as fh:
            json.dump({"bbox": [minx, miny, maxx, maxy], "geometry": geometry}, fh)
        return None
    except Exception as e:
        print(f"[{code}] Boundary preparation failed: {e}")
        return code


def build_subset_files(
    code: str,
    level_dir: str,
    boundaries_dir: str,
    snapshot_gol: str,
    snapshot_pbf: str | None = None,
    refilter_gol_pbf: bool = False,
    gol_mem_limit: str = GOL_MEM_LIMIT,
) -> tuple[str, str] | None:
    """Extract PBF -> gol build (GOL) -> gol save (GOB) for one subset.

    Uses osmium's bounded-memory complete_ways extraction when snapshot_pbf is
    provided; otherwise uses gol query against snapshot_gol. When
    refilter_gol_pbf is true, osmium spatially re-filters gol's PBF before the
    build, removing global members pulled in by recursive relation closure.
    gol_mem_limit caps each gol container (query, build, save).

    Thread-safe. Returns None on success, ("skipped", code) when the boundary
    matches no features, ("failed", code) on error.
    """
    subset_dir = f"{level_dir}/{code}"
    pbf_path = f"{subset_dir}/{code}-latest.osm.pbf"
    gol_path = f"{subset_dir}/{code}-latest.osm.gol"
    gob_path = f"{subset_dir}/{code}-latest.osm.gob"
    marker_path = f"{subset_dir}/.built"
    marker_value = "built-refiltered" if refilter_gol_pbf else "built"
    # Osmium infers the input format from the filename, so temporary PBFs must
    # retain a recognized .osm.pbf suffix.
    query_pbf_path = f"{subset_dir}/{code}-gol-query.tmp.osm.pbf"

    # Idempotent retries: gol writes all outputs in place, so mere file
    # existence cannot distinguish complete from truncated (killed task).
    # Only the marker, written after the last step, proves completeness.
    if _marker_matches(marker_path, marker_value):
        print(f"[{code}] Already built, skipping")
        return None

    try:
        os.makedirs(subset_dir, exist_ok=True)
        for stale in (
            pbf_path,
            query_pbf_path,
            gol_path,
            f"{gol_path}.tmp",
            gob_path,
            f"{gob_path}.tmp",
            f"{gob_path}.tmp.tmp",
        ):
            if os.path.exists(stale):
                os.remove(stale)
        tmp_dir = f"{subset_dir}/.tmp"
        os.makedirs(tmp_dir, exist_ok=True)

        osmium_boundary_path = f"{subset_dir}/{code}.osmium.geojson"
        if snapshot_pbf is not None or refilter_gol_pbf:
            # gol needs a bare GeoJSON geometry, while osmium requires a
            # Feature or FeatureCollection. Build the wrapper from the metadata
            # sidecar so both extractors use exactly the same prepared geometry.
            with open(f"{boundaries_dir}/{code}.meta.json", "r", encoding="utf-8") as fh:
                geometry = json.load(fh)["geometry"]
            with open(osmium_boundary_path, "w", encoding="utf-8") as fh:
                json.dump({
                    "type": "Feature",
                    "properties": {},
                    "geometry": geometry,
                }, fh)

        if snapshot_pbf is None:
            print(f"[{code}] gol query -> pbf")
            query_output_path = query_pbf_path if refilter_gol_pbf else pbf_path
            query = shlex.join([
                "gol", "query", snapshot_gol, "*",
                "--area", f"{boundaries_dir}/{code}.prepared.geojson",
                "-f", "pbf",
            ])
            run_in_container(f"{query} > {shlex.quote(query_output_path)}", mem_limit=gol_mem_limit,
                             label=f"[{code}] gol query")

            if os.path.getsize(query_output_path) < EMPTY_PBF_THRESHOLD_BYTES:
                print(f"[{code}] Empty extract ({os.path.getsize(query_output_path)} bytes), skipping")
                shutil.rmtree(subset_dir, ignore_errors=True)
                return ("skipped", code)

            if refilter_gol_pbf:
                print(f"[{code}] osmium complete_ways post-filter -> pbf")
                run_in_container(
                    [
                        "extract",
                        "--strategy", "complete_ways",
                        "--polygon", osmium_boundary_path,
                        "--set-bounds",
                        "--overwrite",
                        "--output", pbf_path,
                        query_pbf_path,
                    ],
                    image=OSMIUM_IMAGE,
                    mem_limit=OSMIUM_MEM_LIMIT,
                    shell=False,
                )
                print(
                    f"[{code}] post-filtered PBF: "
                    f"{os.path.getsize(query_pbf_path):,} -> {os.path.getsize(pbf_path):,} bytes"
                )
                os.remove(query_pbf_path)
        else:
            print(f"[{code}] osmium extract (complete_ways) -> pbf")
            run_in_container(
                [
                    "extract",
                    "--strategy", "complete_ways",
                    "--polygon", osmium_boundary_path,
                    "--set-bounds",
                    "--overwrite",
                    "--output", pbf_path,
                    snapshot_pbf,
                ],
                image=OSMIUM_IMAGE,
                mem_limit=OSMIUM_MEM_LIMIT,
                shell=False,
            )

        if os.path.getsize(pbf_path) < EMPTY_PBF_THRESHOLD_BYTES:
            print(f"[{code}] Empty extract ({os.path.getsize(pbf_path)} bytes), skipping")
            shutil.rmtree(subset_dir, ignore_errors=True)
            return ("skipped", code)

        print(f"[{code}] gol build")
        build = shlex.join(["gol", "build", "--yes", gol_path, pbf_path])
        run_in_container(build, env={"TMPDIR": tmp_dir}, mem_limit=gol_mem_limit, label=f"[{code}] gol build")

        print(f"[{code}] gol save")
        save = shlex.join(["gol", "save", gol_path, gob_path])
        run_in_container(save, mem_limit=gol_mem_limit, label=f"[{code}] gol save")

        shutil.rmtree(tmp_dir, ignore_errors=True)
        with open(marker_path, "w", encoding="utf-8") as fh:
            fh.write(marker_value)
        return None
    except Exception as e:
        from docker.errors import ContainerError

        if isinstance(e, ContainerError):
            stderr = e.stderr.decode() if isinstance(e.stderr, bytes) else (e.stderr or "")
            print(f"[{code}] Build failed (exit {e.exit_status}):\n{stderr.strip()}")
        else:
            print(f"[{code}] Build failed: {e}")
        return ("failed", code)


def parquet_copy_sql(code: str, output_path: str, boundaries_dir: str, snapshot_parquet: str) -> str:
    """Return the DuckDB COPY statement extracting one subset GeoParquet.

    Same schema as the planet file (osm_type, osm_id, tags, bbox, geometry);
    the bbox prefilter drives row-group pruning (the planet file is
    spatially sorted), ST_Intersects against the simplified boundary decides
    membership. There is deliberately no ORDER BY: insertion order is
    preserved, so subsets inherit the planet layout (Hilbert order of bbox
    centers, large geometries at the end) without a per-subset sort.
    """
    with open(f"{boundaries_dir}/{code}.meta.json", "r", encoding="utf-8") as fh:
        meta = json.load(fh)
    minx, miny, maxx, maxy = meta["bbox"]
    geometry_json = json.dumps(meta["geometry"]).replace("'", "''")

    return f"""
COPY (
    SELECT osm_type, osm_id, tags, bbox, geometry
    FROM read_parquet('{snapshot_parquet}')
    WHERE bbox.xmax >= {minx} AND bbox.xmin <= {maxx}
      AND bbox.ymax >= {miny} AND bbox.ymin <= {maxy}
      AND ST_Intersects(ST_GeomFromGeoJSON('{geometry_json}'), geometry)
) TO '{output_path}' (
    FORMAT PARQUET,
    CODEC 'zstd',
    COMPRESSION_LEVEL 6,
    PARQUET_VERSION v2,
    ROW_GROUP_SIZE {ROW_GROUP_SIZE},
    ROW_GROUP_SIZE_BYTES '{ROW_GROUP_SIZE_BYTES}'
);
"""


def _extract_parquet(
    code: str,
    level_dir: str,
    boundaries_dir: str,
    snapshot_parquet: str,
    work_dir: str,
    share: int = 1,
) -> bool:
    """Extract one subset GeoParquet in its own DuckDB container.

    share is the number of extractions running side by side: this one gets
    1/share of the GeoParquet memory and thread envelope. Thread-safe. Returns
    True on success.
    """
    subset_dir = f"{level_dir}/{code}"
    parquet_path = f"{subset_dir}/{code}-latest.osm.parquet"
    tmp_path = f"{parquet_path}.tmp"
    sql_path = f"{subset_dir}/extract.sql"
    # One spill directory per extraction: concurrent DuckDB processes number
    # their temporary files the same way and must not share one.
    temp_dir = f"{subset_dir}/.duckdb-temp"
    mem_limit = f"{PARQUET_CONTAINER_MEM_GIB // share}g"
    try:
        os.makedirs(temp_dir, exist_ok=True)
        # extension_directory must be set BEFORE INSTALL: the container user
        # has no writable HOME, and the cache avoids ~3,000 re-downloads.
        with open(sql_path, "w", encoding="utf-8") as fh:
            fh.write(f"""
SET extension_directory='{work_dir}/.duckdb-extensions';
SET temp_directory='{temp_dir}';
INSTALL 'spatial'; LOAD 'spatial';
SET memory_limit='{PARQUET_DUCKDB_MEMORY_GIB // share}GB';
SET threads={max(1, PARQUET_DUCKDB_THREADS // share)};
{parquet_copy_sql(code, tmp_path, boundaries_dir, snapshot_parquet)}
""")
        print(f"[{code}] duckdb parquet extract")
        run_in_container(
            f"{work_dir}/duckdb -f {shlex.quote(sql_path)}",
            env={"HOME": work_dir},
            mem_limit=mem_limit,
            label=f"[{code}] duckdb parquet extract",
        )
        os.rename(tmp_path, parquet_path)
        os.remove(sql_path)
        return True
    except Exception as e:
        from docker.errors import ContainerError

        if isinstance(e, ContainerError):
            stderr = e.stderr.decode() if isinstance(e.stderr, bytes) else (e.stderr or "")
            print(f"[{code}] Parquet extraction failed (exit {e.exit_status}, cap {mem_limit}):\n{stderr.strip()}")
        else:
            print(f"[{code}] Parquet extraction failed: {e}")
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        return False
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def run_parquet_batch(
    codes: list[str],
    level_dir: str,
    boundaries_dir: str,
    snapshot_parquet: str,
    work_dir: str,
    workers: int = 1,
) -> set[str]:
    """Extract subset GeoParquet files for a batch of codes.

    Each code runs in its own DuckDB container, so a single failure doesn't
    kill the batch. Up to workers containers run side by side and split the
    GeoParquet memory and thread envelope between them: most extractions are
    small and dominated by fixed costs (container start, reading the planet
    file's footer), so they gain nothing from a whole envelope each. An
    extraction that fails with its reduced share (a large subset) is retried
    alone with the full envelope. Returns the set of failed codes.
    """
    from concurrent.futures import ThreadPoolExecutor

    pending = []
    for code in codes:
        # Safe existence check: the final path only ever appears via a
        # rename, so it can never be a truncated partial file.
        if os.path.exists(f"{level_dir}/{code}/{code}-latest.osm.parquet"):
            print(f"[{code}] Parquet already extracted, skipping")
        else:
            pending.append(code)

    def extract(code: str, share: int) -> bool:
        return _extract_parquet(code, level_dir, boundaries_dir, snapshot_parquet, work_dir, share=share)

    share = min(workers, len(pending))
    if share > 1:
        with ThreadPoolExecutor(max_workers=share) as executor:
            succeeded = list(executor.map(lambda code: extract(code, share), pending))
        pending = [code for code, ok in zip(pending, succeeded) if not ok]
        if pending:
            print(f"Retrying {len(pending)} extraction(s) alone with the full memory envelope: {pending}")

    return {code for code in pending if not extract(code, 1)}


def upload_subset(code: str, name: str, level: str, level_dir: str, hook) -> str | None:
    """Upload the four subset files for one code using a pre-created R2IndexHook.

    Thread-safe once the hook's client exists: only hook.get_conn() needs the
    Airflow task context, so the caller resolves it on the main task thread
    first. Returns the code on failure, None on success.
    """
    subset_dir = f"{level_dir}/{code}"
    try:
        for _fmt, suffix, subfolder, version, media_type, tags in SUBSET_FORMATS:
            extension = suffix.rsplit(".", 1)[-1]
            hook.upload(
                bucket=R2_BUCKET,
                category="openstreetmap",
                destination_filename=f"{code}-latest.{suffix}",
                destination_path=f"osm/{level}/{code}/{subfolder}",
                destination_version=version,
                entity=f"{code.lower()}-{subfolder}",
                extension=extension,
                media_type=media_type,
                name=name,
                source=f"{subset_dir}/{code}-latest.{suffix}",
                subcategory=level,
                tags=sorted(tags + [level, code.lower()]),
            )
        return None
    except Exception as e:
        print(f"[{code}] Upload failed: {e}")
        return code


def process_subset_batch(
    codes: list[str],
    names: dict[str, str],
    level: str,
    level_dir: str,
    boundaries_dir: str,
    snapshot_gol: str,
    snapshot_parquet: str,
    work_dir: str,
    r2index_conn_id: str,
    build_workers: int = 2,
    snapshot_pbf: str | None = None,
    refilter_gol_pbf: bool = False,
    gol_mem_limit: str = GOL_MEM_LIMIT,
    parquet_workers: int = 1,
    upload_workers: int = 1,
) -> None:
    """Full pipeline for one batch: build PBF/GOL/GOB, extract parquet, upload.

    When snapshot_pbf is provided, PBF extraction uses osmium instead of gol;
    callers should reserve this bounded-memory path for planet-scale batches.
    refilter_gol_pbf removes recursive relation closure from gol-produced PBFs.
    Up to build_workers gol containers capped at gol_mem_limit run at once, so
    the calling task must reserve build_workers x gol_mem_limit pool slots.
    The later phases stay inside that reservation whatever their worker
    counts: parquet_workers DuckDB containers share one GeoParquet envelope
    (64g), and each of the upload_workers in-process uploads buffers at most
    ~2 GiB of multipart parts.
    Raises AirflowException when any code fails; skipped codes (empty extracts)
    are reported but do not fail the batch. Uploaded subset outputs are removed
    to bound disk usage; a {code}.done marker records success.
    """
    from concurrent.futures import ThreadPoolExecutor

    from airflow.exceptions import AirflowException
    from elaunira.airflow.providers.r2index.hooks import R2IndexHook

    done_marker_value = "uploaded-refiltered" if refilter_gol_pbf else "uploaded"
    codes = [
        code for code in codes
        if not _marker_matches(f"{level_dir}/{code}.done", done_marker_value)
    ]
    if not codes:
        print("All codes in batch already uploaded")
        return

    with ThreadPoolExecutor(max_workers=build_workers) as executor:
        build_results = list(executor.map(
            lambda code: build_subset_files(
                code,
                level_dir,
                boundaries_dir,
                snapshot_gol,
                snapshot_pbf=snapshot_pbf,
                refilter_gol_pbf=refilter_gol_pbf,
                gol_mem_limit=gol_mem_limit,
            ),
            codes,
        ))

    results = [r for r in build_results if r is not None]
    failed = {code for status, code in results if status == "failed"}
    skipped = {code for status, code in results if status == "skipped"}
    if skipped:
        print(f"Skipped {len(skipped)} empty extract(s): {sorted(skipped)}")

    parquet_codes = [c for c in codes if c not in failed and c not in skipped]
    failed |= run_parquet_batch(
        parquet_codes, level_dir, boundaries_dir, snapshot_parquet, work_dir, workers=parquet_workers,
    )

    hook = R2IndexHook(r2index_conn_id=r2index_conn_id)
    # Resolving the Airflow connection needs the task context, so it happens
    # here on the main thread; the client it returns is safe to share.
    hook.get_conn()

    def upload_and_finalize(code: str) -> str | None:
        if upload_subset(code, names.get(code, code), level, level_dir, hook) is not None:
            return code
        with open(f"{level_dir}/{code}.done", "w", encoding="utf-8") as fh:
            fh.write(done_marker_value)
        shutil.rmtree(f"{level_dir}/{code}", ignore_errors=True)
        return None

    upload_codes = [code for code in codes if code not in failed and code not in skipped]
    # The first upload runs alone: it makes the client create its boto3
    # storage, which must not be initialised from several threads at once.
    upload_results = [upload_and_finalize(code) for code in upload_codes[:1]]
    with ThreadPoolExecutor(max_workers=max(1, upload_workers)) as executor:
        upload_results += executor.map(upload_and_finalize, upload_codes[1:])
    failed |= {code for code in upload_results if code is not None}

    if failed:
        raise AirflowException(f"{len(failed)}/{len(codes)} subset(s) failed: {sorted(failed)}")
