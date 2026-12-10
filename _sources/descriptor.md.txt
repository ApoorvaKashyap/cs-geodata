# Descriptor TOML Reference

Every full conversion pipeline run is driven by a single TOML file — the **descriptor**. It tells `cs-geodata` what spatial entity to build, which base geometry layer to use, which attribute layers to download and join, how to clean/rename/scale columns, and how to partition and size the output Parquet files.

*Why declarative TOML descriptors?* Separating dataset definitions from Python pipeline code allows adding new entities (microwatersheds, waterbodies, tehsils) or new GeoServer attribute layers without modifying or redeploying worker code. It also lets `cs-geodata` record the exact validated descriptor inside `metadata.json` alongside every output dataset for full reproducibility.

Pass the descriptor to the API via `POST /api/v1/vector/layers` as `descriptor_url` (S3 URI, HTTPS URL, GitHub raw URL, or local path accessible to the worker).

---

## Top-Level Fields

| Field | Type | Required | Default | Description |
|---|---|---|---|---|
| `entity` | `str` | Yes | — | Logical name for the base entity unit (e.g. `"mws"`, `"village"`, `"tehsil"`). |
| `key` | `str` | Yes | — | Join key column shared across all layers after renaming (e.g. `"mws_id"`). Also guaranteed to receive a Parquet Bloom filter. |
| `geometry` | `str` | No | `"geometry"` | Geometry column name in the descriptor model. Note: the pipeline standardizes `geom` → `geometry` internally. |
| `base` | `str` | Yes | — | `name` of the `[[layers]]` entry that serves as the base geometry. Must match exactly one `[[layers]]` entry. |
| `active_locations` | `str` | No | `None` | URL or S3 URI to a CSV mapping tehsils to algorithm version numbers (mapped internally to `layer_version`; either key is accepted in TOML). Omit to skip tehsil WFS downloads and process only the base layer. |
| `min_version` | `float` | No | `0.0` | Minimum `Algorithm Version` to include (inclusive). |
| `max_version` | `float` | No | `9999.0` | Maximum `Algorithm Version` to include (inclusive). |
| `super_layer_source` | `str` | No | `None` | Path or S3 URI to a super-layer boundary file (e.g. river basins GeoJSON) used for hierarchical partitioning. **Must be paired with `super_field`.** |
| `super_field` | `str` | No | `None` | Column inside `super_layer_source` copied onto each base entity via centroid-in-polygon spatial join (`ST_Within(ST_Centroid(base_geom), super_geom)`). **Must be paired with `super_layer_source`.** |
| `super_layer_key` | `str` | No | `None` | Informational key column name in the super-layer (not used in joins). |
| `add_admin` | `bool` | No | `false` | When `true`, forces a polygon-intersection join against `TEHSIL_BOUNDS` to populate `state`/`district`/`tehsil` (`List[String]`) for rows with missing admin columns. (Note: if any base entity lacks admin columns after merging, the admin fill also runs automatically.) |

```toml
entity = "mws"
key = "mws_id"
base = "mws_boundaries"
min_version = 1.1
max_version = 2.0
active_locations = "s3://my-bucket/metadata/layer_version.csv"

super_layer_source = "s3://my-bucket/stac_pan_india/basin.geojson"
super_field = "ba_name"
add_admin = true
```

> [!IMPORTANT]
> If `base` points to a pre-converted `.parquet` file (for example, built earlier with `POST /api/v1/vector/create_base_cache`), `run_pipeline` scans that Parquet file directly and skips `convert_base`. Make sure your pre-cached base Parquet already includes `super_field` (by passing `super_layer_source` and `super_field` to `/create_base_cache`), or point `base` at the raw GeoJSON/Shapefile so `run_pipeline` performs the super-layer join on the fly.

### `active_locations` CSV Schema

When `active_locations` (or `layer_version`) is provided, the pipeline expects a CSV with these exact header names:

| Column | Description |
|---|---|
| `State` | Human-readable state name (e.g. `"Karnataka"`). |
| `District` | Human-readable district name (e.g. `"Bengaluru Rural"`). |
| `Tehsil` | Human-readable tehsil/block name (e.g. `"Devanahalli"`). |
| `Algorithm Version` | Numeric version parsed as `Float64` and filtered against `[min_version, max_version]`. |

---

## `[converted_files]` Output Configuration

Partitioning and Parquet row-group sizing are configured per output category via nested `[converted_files.*]` tables.

*Why per-category row group sizes?* Static rows carry multi-KB WKB polygon geometries, so smaller row groups (`22000`) keep spatial bounding-box pruning tight and memory usage bounded. Annual and sub-annual rows are narrow scalar records, so larger row groups (`280000`) improve dictionary/ZSTD compression ratios and scan throughput.

| Section | Field | Type | Default | Description |
|---|---|---|---|---|
| `[converted_files.static]` | `partition_by` | `list[str]` | `None` | Ordered list of Hive partition columns (e.g. `["ba_name"]`). Omit for a single `static.parquet` file. |
| `[converted_files.static]` | `row_group_size` | `int` | `22000` | Target Parquet row group size for static GeoParquet output. |
| `[converted_files.annual]` | `partition_by` | `list[str]` | `None` | Ordered list of Hive partition columns (e.g. `["ba_name", "year"]` or `["year"]`). |
| `[converted_files.annual]` | `row_group_size` | `int` | `280000` | Target Parquet row group size for annual output and intermediate layer sinks. |
| `[converted_files.sub_annual]` | `partition_by` | `list[str]` | `None` | Ordered list of Hive partition columns (e.g. `["ba_name", "year"]` or `["year"]`). |
| `[converted_files.sub_annual]` | `row_group_size` | `int` | `280000` | Target Parquet row group size for sub-annual output. |

```toml
[converted_files.static]
partition_by = ["ba_name"]
row_group_size = 22000

[converted_files.annual]
partition_by = ["ba_name", "year"]
row_group_size = 280000

[converted_files.sub_annual]
partition_by = ["ba_name", "year"]
row_group_size = 280000
```

> [!WARNING]
> If any column listed in `partition_by` (other than temporal columns `"year"` and `"date"`) exists on the base layer and contains `null` values (e.g. polygons falling outside `super_layer_source`), **those rows are dropped before merging** with a warning logged.

---

## `[[layers]]` Entries

Each layer is declared as a TOML array-of-tables (`[[layers]]`) entry. Exactly one entry must match the top-level `base` name; all other `type = "collection"` entries are treated as attribute layers.

> [!NOTE]
> Non-base layers with `type = "item"` are currently ignored by `LayerConversionRequest.attribute_layers` — only `type = "collection"` layers are dispatched to the `meta` queue.

### Layer Fields

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | `str` | Yes | Unique layer identifier. Used to derive the 2-character column prefix for attribute layers (see [Data Checks](data_checks.md)). |
| `type` | `"item" \| "collection"` | Yes | `"item"` for a single pan-India file (used for the base layer); `"collection"` for tehsil-partitioned GeoServer WFS layers. |
| `source` | `str` | (`"item"` base) | Path or S3 URI to the source file (Parquet, GeoJSON, Shapefile, GeoPackage). |
| `url_template` | `str` | (`"collection"`) | WFS URL template containing `{district}` and `{tehsil}` placeholders. |
| `stac_item` | `str` | No | Optional STAC item URL (metadata/informational). |
| `sample_item` | `str` | No | Optional STAC collection URL (metadata/informational). |
| `drop` | `list[str]` | No | Column names or glob patterns (`*`, `?`) to drop after reading (matched case-insensitively). |
| `rename` | `table` | No | Column rename map (`old = "new"`). Supports exact case-insensitive names and single-`*` glob patterns. |
| `scale` | `table` | No | Map of column name or glob pattern (`*`, `?`) to a `float` multiplier (values are cast to `Float64` and multiplied). |

### Base Layer Example (`type = "item"`)

```toml
[[layers]]
name = "mws_boundaries"
type = "item"
source = "s3://my-bucket/base_converted/mws_basins.parquet"
drop = ["id", "fid_*"]

[layers.rename]
uid = "mws_id"
geom = "geometry"
```

### Attribute Layer Example (`type = "collection"`)

The `{district}` and `{tehsil}` placeholders are populated using `clean_label()` (lowercase, non-alphanumeric runs collapsed to `_`).

```toml
[[layers]]
name = "terrain"
type = "collection"
url_template = "https://geoserver.example.org/geoserver/terrain/ows?service=WFS&version=1.0.0&request=GetFeature&typeName=terrain%3A{district}_{tehsil}_cluster&outputFormat=application%2Fjson"
drop = ["area_in_ha", "id"]

[layers.rename]
uid = "mws_id"
terrainClu = "terr_cluster_id"
geom = "geometry"
```

### Glob Patterns in `rename`, `drop`, and `scale`

* **`rename`**: Supports a single `*` wildcard in keys (matched case-insensitively) and substitutes the captured substring into `*` in the target value:
  ```toml
  [layers.rename]
  "k_*" = "kharif_*"   # k_2018 -> kharif_2018, k_2019 -> kharif_2019
  ```
* **`drop`**: Supports `fnmatch`-style `*` and `?` wildcards (case-insensitive):
  ```toml
  drop = ["tmp_*", "fid"]
  ```
* **`scale`**: Supports `fnmatch`-style `*` and `?` wildcards (case-insensitive):
  ```toml
  [layers.scale]
  "area_*" = 0.0001    # converts m² to hectares for every area_* column
  ```

---

## Output Directory Layout

The pipeline writes up to three data outputs plus `metadata.json` under `output_path`:

```text
output_path/
├── metadata.json            # UTC timestamp + full serialized descriptor
├── static/                  # GeoParquet 1.1.0 (when static.partition_by is set)
│   └── ba_name=Cauvery/
│       └── data_0.parquet
├── annual/                  # Long Parquet (when annual.partition_by is set)
│   └── ba_name=Cauvery/
│       └── year=2023/
│           └── data_0.parquet
└── sub-annual/              # Long Parquet (when sub_annual.partition_by is set)
    └── ba_name=Cauvery/
        └── year=2023/
            └── data_0.parquet
```

When `partition_by` is omitted for `static`, a single `output_path/static.parquet` file is written instead of a `static/` directory.

For a complete end-to-end descriptor example and API submission walkthrough, see [Usage Guide](usage.md). For a step-by-step trace of how the pipeline executes a descriptor, see [Data Flow](data_flow.md).
