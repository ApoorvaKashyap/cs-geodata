# Data Flow

This document traces a complete pipeline run — from the initial API call through to the final Parquet files and `metadata.json` on disk or S3 — and explains why each stage is structured the way it is.

---

## Main Vector Pipeline (`POST /api/v1/vector/layers`)

### Step 1 — API receives and enqueues the request

The client sends a `POST /api/v1/vector/layers` request with two fields (`ConversionRequest`):
- `descriptor_url` — S3 URI, HTTPS URL, or GitHub raw URL pointing to the TOML descriptor.
- `output_path` — destination directory for the output Parquet files (local path or `s3://` URI).

FastAPI enqueues `layer_conversion` onto the `layers` Redis queue with a 24-hour (`86400s`) timeout and immediately returns:

```json
{ "task_id": "abc123", "status": "QUEUED" }
```

The client can poll `GET /api/v1/status?task_id=abc123` at any time.

---

### Step 2 — Worker loads and validates the descriptor

An RQ worker dequeues the job and calls `load_descriptor(descriptor_url, output_path)` via `fsspec`, normalizing `active_locations` → `layer_version` and validating the TOML into a `LayerConversionRequest` via Pydantic:
- `base` must match exactly one `[[layers]]` entry by `name`.
- `super_layer_source` and `super_field` must both be set or both absent.

*Why fetch the descriptor on the worker?* The API accepts only a lightweight URL + path so descriptor parsing and S3 fetches never block the FastAPI event loop, and updated descriptors take effect without redeploying the API.

---

### Step 3 — Tehsil version filtering

If `active_locations` (`layer_version`) is provided:
1. `_fetch_version` reads the CSV (`State`, `District`, `Tehsil`, `Algorithm Version`), renames columns to `state_name`, `district_name`, `tehsil_name`, `version`, casts `version` to `Float64`, and sorts by `state_name`.
2. Rows are filtered to `[min_version, max_version]` (inclusive).
3. If `TEST_LIMIT_TEHSILS` is set, the frame is truncated with `.head(TEST_LIMIT_TEHSILS)`.

If `active_locations` is omitted, an empty `tehsils` LazyFrame is constructed: no WFS attribute downloads are scheduled, and only the base layer (plus optional super-layer enrichment and admin boundary fill) is processed.

---

### Step 4 — Base layer fetch & standardization

`_fetch_base` reads the `source` path from the base `[[layers]]` entry:
1. It first tries `pl.scan_parquet(base_layer)`.
2. If that fails (e.g. GeoJSON, Shapefile, GeoPackage), it calls `convert_base` to ingest via DuckDB `ST_Read`, sort by `ORDER BY ST_Hilbert(geom)`, optionally run the centroid-in-polygon super-layer join (`ST_Within(ST_Centroid(b._geom), s._poly)`), and write `{source}.converted.parquet`.

> [!NOTE]
> Because `pl.scan_parquet` returns immediately on existing `.parquet` files, `super_layer_source` / `super_field` enrichment only runs automatically when the base source is non-Parquet. If using a pre-cached Parquet file from `/api/v1/vector/create_base_cache`, ensure the super-layer join was performed when building that cache.

Next, `run_pipeline` applies the base layer's `drop`, `rename` (defaulting `geom` → `geometry`), standardizes `geometry` to WKB with `EPSG:4326`, and applies `scale`.

---

### Step 5 — Parallel per-tehsil WFS downloads

For every non-base `type = "collection"` layer in `[[layers]]`, `_create_tehsil_map` converts each active tehsil's state/district/tehsil names into lowercase underscore slugs via `clean_label()` and enqueues one `download_and_convert_geojson` job onto the `meta` queue (`job_timeout=3600`).

Each `meta` worker:
1. Fills `{district}` and `{tehsil}` into `url_template` and fetches GeoJSON via HTTP (`timeout=30`).
2. Reads the GeoJSON with `polars_st.read_file` (skipping empty responses).
3. Applies `rename_and_drop` (which also lowercases all column names) and `apply_scaling`.
4. Normalizes `geom` → `geometry` and tags every row with `state`, `district`, and `tehsil`.
5. Writes ZSTD Parquet to `{TEMP_PATH}/{layer}_{district}_{tehsil}.parquet` and deletes the temporary GeoJSON.

The orchestrator polls `poll_completion` every 5 seconds until all `meta` tasks are `finished` or `failed`, then lazily scans `{TEMP_PATH}/{layer}_*.parquet` per layer with `pl.concat(..., how="diagonal_relaxed")`.

---

### Step 6 — Per-layer post-processing & materialization

For each attribute layer, the orchestrator runs in order:
1. `split_cols` — parses range strings (e.g. `"30 - 200"`) into `col_min` / `col_max` `Float64` columns.
2. `unnest_json_cols` — sniffs JSON dictionary strings in `prefix_YYYY` columns and expands them into typed columns.
3. `prefix_cols` — prepends a 2-character layer prefix (e.g. `te_` for `terrain`) to non-common columns to avoid name collisions during merge.

Each layer is sunk to `{tmpdir}/{layer}.parquet` and re-scanned lazily.

*Why sink intermediate Parquets?* Materializing each cleaned layer breaks Polars' deep logical query plan across dozens of tehsil files and complex regex/JSON expressions, preventing memory spikes and planner slowdowns.

---

### Step 7 — Partition null-check and multi-layer merge

Before merging, if any `partition_by` column (other than `"year"` or `"date"`) exists on `base`, rows with `null` in that partition column are dropped with a warning (typically entities outside the super-layer coverage area).

`merge_all_layers` then:
1. Casts `entity_key` (e.g. `mws_id`) to `Utf8` on `base` and all attribute layers to prevent join type mismatches.
2. Extracts location metadata (`state`, `district`, `tehsil`) from the first available layer in priority order (`terrain`, `soge`, `aquifer`, `cropping_intensity`, `deltaG_fortnight`, `deltaG_well_depth`, then others) and left-joins it onto `base`.
3. Drops `id`, `tehsil`, `district`, `state`, `geometry`, and `area_in_ha` from each attribute layer (the base layer is authoritative).
4. Deduplicates each attribute layer on `entity_key` (`group_by(entity_key).agg(pl.all().drop_nulls().first())`) because polygons straddling tehsil borders appear in multiple WFS slices.
5. Left-joins every attribute layer onto `base` on `entity_key`.

The merged frame is sunk to `{tmpdir}/merged.parquet` to break the join plan.

---

### Step 8 — Admin boundary fill (optional / automatic fallback)

If any base entity had no matching attribute data (`missing_df.height > 0`) or `add_admin = true` is set in the descriptor, `fill_missing_admin_boundaries` checks for rows with null or blank `state`:
- Rows that already have scalar admin strings are wrapped into 1-element `List[String]` values.
- Missing rows are spatially joined in **batches of 25,000** via DuckDB `ST_Intersects` against `TEHSIL_BOUNDS` (`STATE`, `District`, `TEHSIL`, `geom`), normalized (title-case, disputed-territory labels stripped), and aggregated into sorted, deduplicated `List[String]` columns.

*Why `List[String]` and 25,000-row batches?* Large entities like watersheds frequently cross multiple tehsil or district borders; storing lists preserves every overlapping jurisdiction without duplicating geometry rows, while batching prevents DuckDB spatial joins from exceeding `DUCKDB_MEMORY_LIMIT`.

*(Note: If every row already has non-empty admin columns, `fill_missing_admin_boundaries` leaves the scalar strings untouched.)*

---

### Step 9 — Column classification, GeoParquet & Bloom filters, and metadata

`classify_columns` assigns every column in `merged.parquet` to `static`, `sub-annual`, or `annual` (dropping columns containing `"net"`):

1. **Static (`_write_static_geoparquet_duckdb`)**:
   - Exported via DuckDB `COPY` with `ST_SetCRS(..., 'EPSG:4326')` and a `bbox` struct (`xmin`, `ymin`, `xmax`, `ymax`).
   - Post-processed row-group-by-row-group via PyArrow (`_patch_geoparquet_metadata`) to upgrade GeoParquet metadata from `1.0.0` to **`1.1.0`**, inject `covering.bbox`, and add **Bloom filters** on `entity_key`, string columns containing `"id"`, and non-ID string columns (excluding `geometry`) with $\ge 30\%$ distinct values in row group 0.
   - Written to `{output_path}/static.parquet` (unpartitioned) or `{output_path}/static/<partition>=<val>/data_N.parquet` (Hive-partitioned).

2. **Annual & Sub-Annual (`_write_temporal_parquet_polars`)**:
   - Wide temporal columns are grouped by date (`YYYY-MM-DD`) or year (`YYYY`) and resolved to the widest numeric supertype across periods (`Boolean < Int8..64 < Float32 < Float64`).
   - Each time-period slice is sunk individually to a temporary Parquet file before scanning and writing via `pl.PartitionBy` (if `partition_by` is set). *Why sink per slice?* Avoiding a single `N_periods × 15M_rows` `concat` plan prevents Polars from materializing the full exploded table in RAM.
   - Post-processed with `_apply_bloom_filters_to_dir` and `_normalize_parquet_filenames` (`00000000.parquet` → `data_0.parquet`).

3. **Metadata & Cleanup**:
   - Writes `{output_path}/metadata.json` containing `created_at` (UTC ISO-8601), `timezone`, and the serialized `LayerConversionRequest`.
   - Deletes `{tmpdir}` and any `*.parquet` scratch files in `TEMP_PATH`.

---

## Standardise Pipeline (`POST /api/v1/vector/standardise`)

When you already have pre-built `static`, `annual`, and/or `sub-annual` Parquet files and want to apply `cs-geodata`'s cloud-native optimizations without re-running GeoServer downloads or merges, `run_standardise` executes:

1. Reads `static_input` in DuckDB, computes a Hilbert sort order (`ORDER BY [partition_by,] ST_Hilbert(geom)`), exports a lightweight `(key, h_index)` mapping table if temporal inputs are present, and writes GeoParquet `1.1.0` with `bbox` and Bloom filters.
2. Joins `annual_input` and/or `sub_annual_input` against `h_index` on `key`, sorts by `[partition_by, year, h_index]`, drops `h_index`, and writes partitioned or single-file Parquet with Bloom filters and `data_N.parquet` naming.
   *Why `h_index`?* Temporal Parquet files lack geometry columns, so they cannot be Hilbert-sorted directly. Propagating `h_index` from the static layer aligns temporal row groups with the exact same spatial locality as `static`.
3. Writes `{output_path}/metadata.json`.

---

## Status Polling

Poll `GET /api/v1/status?task_id={task_id}` to inspect job progress (`queued`, `started`, `finished`, `failed`, or `not found`).

## Flow Diagram

```{mermaid}
sequenceDiagram
    participant Client
    participant API as API (FastAPI)
    participant Redis as Redis (RQ)
    participant Worker as Layer Worker
    participant Meta as Meta Workers
    participant GeoServer as GeoServer WFS
    participant Storage as Storage (S3/Local)

    Client->>API: POST /api/v1/vector/layers (descriptor_url, output_path)
    API->>Redis: Enqueue layer_conversion (layers queue)
    API-->>Client: { task_id, status: "QUEUED" }

    Worker->>Redis: Dequeue job
    Worker->>Storage: Fetch & validate TOML descriptor
    Worker->>Storage: Fetch active_locations CSV & filter versions
    Worker->>Storage: Read or convert base layer (Hilbert + super-layer)

    loop For each collection layer × active tehsil
        Worker->>Redis: Enqueue job (meta queue)
    end

    par Parallel tehsil ingestion
        Meta->>GeoServer: Fetch WFS GeoJSON
        Meta->>Storage: Write cleaned temp Parquet
    end

    Worker->>Storage: Scan temp Parquets, split/unnest/prefix & merge
    Worker->>Storage: Optional admin boundary fill (TEHSIL_BOUNDS)
    Worker->>Storage: Write GeoParquet 1.1.0 + Temporal + Bloom filters + metadata.json

    Client->>API: GET /api/v1/status?task_id={id}
    API->>Redis: Lookup in layers -> base -> meta
    API-->>Client: { status: "finished" }
```
