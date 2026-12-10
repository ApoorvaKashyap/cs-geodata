# Base Layer Pipeline

Before attribute layers can be processed and joined, `cs-geodata` needs a structured, spatially optimized **Base Layer** representing the core geographic entities (such as microwatersheds, waterbodies, or tehsils).

The base conversion logic (`convert_base` in `src/conversion/helpers/api.py`) can be triggered in two ways:
1. **Explicitly** via `POST /api/v1/vector/create_base_cache` to pre-build and cache a reusable base Parquet file.
2. **Automatically** during `POST /api/v1/vector/layers` if the base layer's `source` in the descriptor is not already a readable Parquet file (e.g. raw GeoJSON, Shapefile, or GeoPackage).

## 1. Format Standardization
Raw geographic data (local or `s3://`) is ingested via DuckDB's spatial extension (`ST_Read`).
* **Process**: All non-geometry columns are preserved (`* EXCLUDE (geom)`), and the `geom` column is explicitly converted to Well-Known Binary (`ST_AsWKB(geom) AS geom`).
* **Why**: Keeping the column as `geom` in WKB binary ensures downstream Polars + `polars-st` stages in `run_pipeline` can lazily scan the Parquet file and uniformly apply `geom -> geometry` and `EPSG:4326` standardization without re-invoking GDAL.

## 2. Spatial Sorting (Hilbert Curve)
To dramatically improve spatial query pruning and Parquet compression, the base layer is globally sorted along a space-filling curve.
* **Process**: `ORDER BY ST_Hilbert(geom)`.
* **Why**: A Hilbert curve maps 2D geographic coordinates onto a 1D ordering while preserving spatial locality. Entities that are physically adjacent on Earth end up stored consecutively in the same Parquet row groups. When combined with GeoParquet `bbox` statistics and a `22000`-row group size, spatial bounding-box queries skip almost every non-overlapping row group on S3 or disk.

## 3. Super-Layer Spatial Join (Enrichment)
Often a base entity (such as a microwatershed) must be tagged with a parent region (such as a river basin `ba_name`) so downstream outputs can be Hive-partitioned.
* **Process**: When both `super_layer_source` and `super_field` are provided, `_convert_base_sync` runs a **two-step** pipeline:
  1. Hilbert-sort the raw base layer into a temporary local Parquet file (`_base_hilbert.parquet`).
  2. Load `super_layer_source` into a DuckDB table `_super` and execute a `LEFT JOIN` using centroid-in-polygon containment:
     ```sql
     ON ST_Within(ST_Centroid(b._geom), s._poly)
     ORDER BY b._rn
     ```
* **Why two steps with `ROW_NUMBER()`?** Joining directly before sorting forces DuckDB to carry wide super-layer geometries through the global Hilbert sort, and joining after without `ORDER BY b._rn` can scramble the Hilbert order. Recording `_rn` on the Hilbert-sorted intermediate file guarantees the final output keeps its exact spatial sort order.
* **Why centroid-in-polygon instead of polygon intersection?** Full `ST_Intersects` would duplicate a base entity row whenever it slightly straddles a basin boundary. `ST_Within(ST_Centroid(...), ...)` deterministically assigns each entity to at most one partition while running orders of magnitude faster.

## 4. Optimized Export
* **Process**: Writes a ZSTD-compressed Parquet file using `PARQUET_COMPRESSION_LEVEL` (default `15`) and `row_group_size=22000`.
* **Why**: `22000` rows per group keeps each row group's byte footprint manageable for wide WKB polygon geometries while keeping bounding-box metadata granular enough for effective spatial pruning.
