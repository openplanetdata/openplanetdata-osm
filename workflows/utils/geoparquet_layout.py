"""Shared physical layout for OSM GeoParquet exports."""
ROW_GROUP_SIZE = 122880
# Fixed global bounds ensure comparable keys across regional extracts.
# Use bbox centers, not geometry transformations; null keys sort last.
LARGE_BBOX_THRESHOLD = 1.0
SPATIAL_ORDER = f"""CASE WHEN greatest(bbox.xmax-bbox.xmin, bbox.ymax-bbox.ymin) > {LARGE_BBOX_THRESHOLD:g} THEN 1 ELSE 0 END,
ST_Hilbert(
    ST_Point((bbox.xmin + bbox.xmax) / 2.0,
             (bbox.ymin + bbox.ymax) / 2.0),
    ST_Extent(ST_MakeEnvelope(-180, -90, 180, 90))
) NULLS LAST, osm_type, osm_id"""
