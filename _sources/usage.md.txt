# Usage Guide

This guide walks through how to operate `cs-geodata` from start to finish: starting the service, authoring a TOML descriptor, calling every REST endpoint with concrete inputs, monitoring background jobs, and inspecting the resulting GeoParquet/Parquet outputs.

---

## Choosing the Right Workflow

`cs-geodata` supports three entrypoints depending on where your data starts:

1. **Full Conversion (`POST /api/v1/vector/layers`)**: Use this when starting from a base geometry layer + GeoServer WFS attribute layers defined in a TOML descriptor. It downloads tehsil slices in parallel, cleans/merges them, fills missing admin boundaries, and exports cloud-native `static`, `annual`, and `sub-annual` datasets.
2. **Pre-Caching a Base Layer (`POST /api/v1/vector/create_base_cache`)**: Optional preparation step. Use this when converting a massive pan-India raw geometry file (GeoJSON/Shapefile/GeoPackage) into a Hilbert-sorted Parquet with super-layer tags (`ba_name`) once, so multiple descriptor runs can scan it immediately.
3. **Standardising Existing Parquets (`POST /api/v1/vector/standardise`)**: Use this when you already have `static` (and optionally `annual` / `sub-annual`) Parquet files and want to apply Hilbert sorting, `h_index`-aligned temporal ordering, GeoParquet `1.1.0` + `bbox`, Bloom filters, and Hive partitioning without fetching anything from GeoServer.

---

## Step 1 — Start & Verify the Service

Ensure `.env` is configured (see [Configuration & Settings](settings.md)) and start the Docker Compose stack:

```bash
docker compose up -d --build
```

Verify Redis and all three RQ worker queues (`layers`, `base`, `meta`) are online using **`GET /`**:

```bash
curl -s http://localhost:8000/
```

Expected response:

```json
{
  "status": "ok",
  "message": "All systems connected! Layers workers: 1 Base workers: 1 Meta workers: 1"
}
```

* **Input**: None.
* **Why run this first?** If `status` is `"error"`, jobs submitted to `POST` endpoints will sit in `"queued"` state until workers connect.

---

## Step 2 — Author a Descriptor File

Create a TOML descriptor describing your entity, join key, optional version CSV, optional super-layer partitioning, output row-group/partition settings, and `[[layers]]`.

### Complete Descriptor Example (`mws_descriptor.toml`)

```toml
# Core entity identity
entity = "mws"
key = "mws_id"
geometry = "geometry"
base = "mws_boundaries"

# Tehsil manifest filtering (optional; omit to process only the base layer)
active_locations = "s3://corestack-data/metadata/layer_version.csv"
min_version = 1.1
max_version = 2.0

# Hierarchical super-layer enrichment (both must be set together, or both omitted)
super_layer_source = "s3://corestack-data/boundaries/river_basins.geojson"
super_field = "ba_name"

# Fill missing state/district/tehsil lists via TEHSIL_BOUNDS polygon intersection
add_admin = true

# Per-output Hive partitioning & Parquet row group sizes
[converted_files.static]
partition_by = ["ba_name"]
row_group_size = 22000

[converted_files.annual]
partition_by = ["ba_name", "year"]
row_group_size = 280000

[converted_files.sub_annual]
partition_by = ["ba_name", "year"]
row_group_size = 280000

# 1. Base Geometry Layer (must match top-level `base` name)
[[layers]]
name = "mws_boundaries"
type = "item"
source = "s3://corestack-data/base_converted/mws_basins.parquet"
drop = ["id", "fid_*"]

[layers.rename]
uid = "mws_id"
geom = "geometry"

# 2. Static Attribute Layer (WFS collection partitioned by district & tehsil)
[[layers]]
name = "terrain"
type = "collection"
url_template = "https://geoserver.example.org/geoserver/terrain/ows?service=WFS&version=1.0.0&request=GetFeature&typeName=terrain%3A{district}_{tehsil}_cluster&outputFormat=application%2Fjson"
drop = ["id", "area_in_ha"]

[layers.rename]
uid = "mws_id"
terrainClu = "terr_cluster_id"
geom = "geometry"

# 3. Annual Attribute Layer with glob rename & unit scaling
[[layers]]
name = "cropping_intensity"
type = "collection"
url_template = "https://geoserver.example.org/geoserver/ci/ows?service=WFS&version=1.0.0&request=GetFeature&typeName=ci%3A{district}_{tehsil}_ci&outputFormat=application%2Fjson"
drop = ["id"]

[layers.rename]
uid = "mws_id"
"k_*" = "kharif_*"
geom = "geometry"

[layers.scale]
"area_*" = 0.0001

# 4. Sub-Annual Attribute Layer (columns ending in YYYY-MM-DD)
[[layers]]
name = "deltaG_fortnight"
type = "collection"
url_template = "https://geoserver.example.org/geoserver/deltag/ows?service=WFS&version=1.0.0&request=GetFeature&typeName=deltag%3A{district}_{tehsil}_fortnight&outputFormat=application%2Fjson"
drop = ["id"]

[layers.rename]
uid = "mws_id"
geom = "geometry"
```

### Example `active_locations` CSV

The CSV referenced by `active_locations` must include these exact column headers:

```text
State,District,Tehsil,Algorithm Version
Karnataka,Bengaluru Rural,Devanahalli,1.2
Karnataka,Bengaluru Rural,Doddaballapura,1.5
Maharashtra,Pune,Haveli,2.0
```

Rows outside `[min_version, max_version]` are filtered out before dispatching WFS requests.

> [!TIP]
> For fast local testing without downloading pan-India data, set `TEST_LIMIT_TEHSILS=3` in `.env` so only the first 3 filtered tehsils are queued.

---

## Step 3 — Submit Requests to the API

Below are usage details and full input payloads for every `POST` and `GET` endpoint exposed by `cs-geodata`.

### 1. Pre-Cache a Base Layer — `POST /api/v1/vector/create_base_cache`

Converts a raw vector file (`GeoJSON`, `Shapefile`, `GeoPackage`) into a Hilbert-sorted Parquet file and optionally attaches a super-layer field (`ba_name`) via centroid-in-polygon join.

**Input Schema (`BaseLayers`)**:
* `base_layer_source` (`str`, required): Path or `s3://` URI to raw base geometries (must have a `geom` column).
* `output_path` (`str`, required): Destination `.parquet` path or `s3://` URI.
* `super_layer_source` (`str | null`, optional): Boundary file path/URI for hierarchical tagging.
* `super_field` (`str | null`, optional): Column in `super_layer_source` to copy onto each base entity.

```bash
curl -X POST http://localhost:8000/api/v1/vector/create_base_cache \
  -H "Content-Type: application/json" \
  -d '{
    "base_layer_source": "s3://corestack-data/raw/mws_pan_india.gpkg",
    "output_path": "s3://corestack-data/base_converted/mws_basins.parquet",
    "super_layer_source": "s3://corestack-data/boundaries/river_basins.geojson",
    "super_field": "ba_name"
  }'
```

Response:

```json
{
  "task_id": "2c91a4d0-6f7b-4111-9a22-abcdef012345",
  "status": "QUEUED"
}
```

> [!IMPORTANT]
> If your descriptor's base `source` points to this pre-cached `.parquet` file, `run_pipeline` scans it directly and skips re-converting it — so pass `super_layer_source` and `super_field` here when creating the cache if you plan to partition by `ba_name`.

---

### 2. Run Full Layer Conversion — `POST /api/v1/vector/layers`

Submits a descriptor URL and output directory to run the full download, clean, merge, admin-fill, and Parquet export pipeline.

**Input Schema (`ConversionRequest`)**:
* `descriptor_url` (`str`, required): `s3://`, `https://`, GitHub raw URL, or worker-accessible local path to the `.toml` descriptor.
* `output_path` (`str`, required): Local directory or `s3://` prefix for `static`, `annual`, `sub-annual`, and `metadata.json`.

```bash
curl -X POST http://localhost:8000/api/v1/vector/layers \
  -H "Content-Type: application/json" \
  -d '{
    "descriptor_url": "https://raw.githubusercontent.com/org/repo/main/descriptors/mws_descriptor.toml",
    "output_path": "s3://corestack-data/cloud_native/mws/"
  }'
```

Response:

```json
{
  "task_id": "7f3c8e90-1a2b-4c5d-8e9f-0123456789ab",
  "status": "QUEUED"
}
```

---

### 3. Standardise Existing Parquet Files — `POST /api/v1/vector/standardise`

Applies Hilbert sorting, `h_index`-aligned temporal ordering, GeoParquet `1.1.0` + `bbox` metadata, Bloom filters, and Hive partitioning to pre-existing Parquet datasets.

**Input Schema (`StandardiseRequest`)**:
* `static_input` (`str`, required): Path/URI to existing static GeoParquet.
* `annual_input` (`str | null`, optional): Path to existing annual Parquet.
* `sub_annual_input` (`str | null`, optional): Path to existing sub-annual Parquet.
* `output_path` (`str`, required): Destination directory for standardised outputs and `metadata.json`.
* `key` (`str | null`, conditional): Primary entity key (e.g. `"mws_id"`). **Required** if `annual_input` or `sub_annual_input` is provided.
* `converted_files` (`object | null`, optional): Per-category `partition_by` (`list[str] | null`) and `row_group_size` (`int`) overrides for `static`, `annual`, and `sub_annual`.

```bash
curl -X POST http://localhost:8000/api/v1/vector/standardise \
  -H "Content-Type: application/json" \
  -d '{
    "static_input": "/data/input/mws_static.parquet",
    "annual_input": "/data/input/mws_annual.parquet",
    "sub_annual_input": "/data/input/mws_sub_annual.parquet",
    "output_path": "/data/standardised/mws",
    "key": "mws_id",
    "converted_files": {
      "static": {
        "partition_by": ["ba_name"],
        "row_group_size": 22000
      },
      "annual": {
        "partition_by": ["ba_name", "year"],
        "row_group_size": 280000
      },
      "sub_annual": {
        "partition_by": ["ba_name", "year"],
        "row_group_size": 280000
      }
    }
  }'
```

Response:

```json
{
  "task_id": "9a8b7c6d-5e4f-3a2b-1c0d-ef9876543210",
  "status": "QUEUED"
}
```

---

### 4. Poll Job Status — `GET /api/v1/status`

Checks the status of any task returned by the `POST` endpoints above.

**Query Parameter**:
* `task_id` (`str`, required): Task UUID from a `POST` response.

```bash
curl -s "http://localhost:8000/api/v1/status?task_id=7f3c8e90-1a2b-4c5d-8e9f-0123456789ab"
```

Response:

```json
{
  "status": "finished"
}
```

Possible values are `"queued"`, `"started"`, `"finished"`, `"failed"`, or `"not found"`.

---

## Step 4 — Inspect & Query the Output

Once the job status is `"finished"`, `output_path` contains:

```text
output_path/
├── metadata.json
├── static/
│   └── ba_name=Cauvery/
│       └── data_0.parquet
├── annual/
│   └── ba_name=Cauvery/
│       └── year=2020/
│           └── data_0.parquet
└── sub-annual/
    └── ba_name=Cauvery/
        └── year=2023/
            └── data_0.parquet
```

You can query the outputs immediately with DuckDB or Polars using Hive partition pruning, `bbox` spatial pruning, and Bloom filter lookups:

```sql
-- DuckDB: fast spatial bounding-box query using GeoParquet covering bbox + Hive pruning
INSTALL spatial; LOAD spatial;
SELECT mws_id, te_terr_cluster_id
FROM read_parquet('output_path/static/**/*.parquet', hive_partitioning = true)
WHERE ba_name = 'Cauvery'
  AND bbox.xmin <= 77.6 AND bbox.xmax >= 77.5
  AND bbox.ymin <= 13.0 AND bbox.ymax >= 12.9;
```

```python
# Polars: point lookup using Bloom filters + partition pruning on annual time series
import polars as pl

df = (
    pl.scan_parquet("output_path/annual/**/*.parquet", hive_partitioning=True)
    .filter((pl.col("ba_name") == "Cauvery") & (pl.col("year") == 2020))
    .filter(pl.col("mws_id") == "123456")
    .collect()
)
```
