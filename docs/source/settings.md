# Configuration & Settings

`cs-geodata` uses [Pydantic Settings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/) (`src/utils/configs.py`) to centralize configuration. Keeping runtime tuning, credentials, and environment paths out of descriptors makes the same TOML descriptor portable across developer laptops, staging containers, and production S3 clusters.

## Precedence

Settings are loaded in the following order of precedence (highest to lowest):

1. **Environment variables** (e.g., `export REDIS_HOST=redis`)
2. **`.env` file** in the project root (UTF-8 encoded; unknown keys are ignored via `extra="ignore"`)
3. **Default values** declared on `Settings` in `src/utils/configs.py`

Variables that hold credentials use Pydantic's `SecretStr` so they are masked in logs, tracebacks, and `.model_dump()` output.

## Environment Variables

### Redis Configuration

* **Required?** **Yes (Mandatory at startup).** Both the FastAPI app and RQ workers ping Redis when initializing the `layers`, `base`, and `meta` queues (`src/work/work_queue.py`) and fail fast if the broker is unreachable. (Defaults work out of the box when Redis runs on `localhost:6379`; inside Docker Compose, set `REDIS_HOST=redis`.)
* **Responsible for:** Connecting `app` and `workers` to the Redis message broker (`src/utils/redis_client.py`) that stores job payloads, queue state, task statuses, and worker heartbeats.

| Variable | Default | Description | Why it exists |
|---|---|---|---|
| `REDIS_HOST` | `"localhost"` | Hostname or IP address of the Redis server. | Set to `"redis"` inside Docker Compose so `app` and `workers` reach the broker container by service name; `"localhost"` works when running natively. |
| `REDIS_PORT` | `6379` | Port number of the Redis server. | Allows pointing at non-standard or tunneled Redis ports. |

---

### AWS / S3 Configuration

* **Required?** **Conditionally required.** Needed whenever descriptors, `active_locations` CSVs, base layers, super-layers, `TEHSIL_BOUNDS`, or `output_path` point to `s3://` URIs (unless credentials are already supplied via an IAM role or `~/.aws/credentials`). Not required for purely local filesystem runs.
* **Responsible for:** Authenticating `s3fs`/`fsspec` and DuckDB's `aws` extension (`PROVIDER credential_chain` in `src/conversion/helpers/duckdb_funcs.py`) so workers can read remote inputs and upload output Parquet files and `metadata.json` to S3.

| Variable | Default | Description | Why it exists |
|---|---|---|---|
| `AWS_ACCESS_KEY_ID` | `""` | AWS access key for S3 access. | Used by `s3fs`/`fsspec` and DuckDB's `aws` credential chain when reading/writing `s3://` URIs. |
| `AWS_SECRET_ACCESS_KEY` | `""` | AWS secret key (`SecretStr`). | Masked in memory/logs to prevent secret leakage. |
| `AWS_REGION` | `"ap-south-1"` | Default AWS region. | Matches CoRE Stack's primary India S3 region so cross-region transfer fees and endpoint resolution errors are avoided. |
| `S3_BASE` | `""` | Base S3 path or bucket prefix. | Optional convenience/reference setting for S3 environments (not directly referenced by pipeline code). |

> [!NOTE]
> DuckDB initializes its S3 secret using `PROVIDER credential_chain`. If you run on EC2/ECS with an IAM role or have `~/.aws/credentials` configured, DuckDB and `s3fs` can authenticate via the standard AWS credential chain without hardcoding keys in `.env`.

---

### CoREStack API Integration

* **Required?** **No (Legacy / Optional).** Active tehsil discovery has migrated from the CoREStack REST API to versioned CSV manifests (`active_locations`), and GeoServer URLs are configured per layer in the descriptor's `url_template`.
* **Responsible for:** Preserving backward compatibility for existing `.env` files and supporting the legacy `get_active()` helper (`src/conversion/helpers/api.py`, currently unused by the pipeline).

| Variable | Default | Description |
|---|---|---|
| `CORESTACK_API_URL` | `""` | Base URL for the legacy CoREStack API (Unused). |
| `CORESTACK_API_KEY` | `""` | Authentication key for the legacy CoREStack API (`SecretStr`, Unused). |
| `BASE_GEOSERVER` | `""` | Base URL for the WFS GeoServer (optional reference; WFS URLs are supplied per layer in the descriptor's `url_template`). |

---

### File Paths

* **Required?** `TEMP_PATH` is **optional** (defaults to `"/tmp/"`), though all `layers` and `meta` workers collaborating on a job must share the same `TEMP_PATH` storage. `TEHSIL_BOUNDS` is **conditionally required** whenever `add_admin = true` or when any base entity lies outside active tehsils and requires admin boundary filling.
* **Responsible for:** Providing scratch disk space where `meta` workers hand off per-tehsil Parquet slices to the `layers` orchestrator, and supplying the authoritative tehsil polygon dataset used by `fill_missing_admin_boundaries()` (`src/conversion/helpers/geojoin.py`).

| Variable | Default | Description | Why it exists |
|---|---|---|---|
| `TEMP_PATH` | `"/tmp/"` | Scratch directory for per-tehsil GeoJSON/Parquet slices downloaded by `meta` workers. | Keeps large intermediate slices on local fast storage (or a mounted volume) and lets the orchestrator lazily glob `{layer}_*.parquet` and clean up `*.parquet` at the end of a run. |
| `TEHSIL_BOUNDS` | `""` | Path or S3 URI to the raw tehsil boundaries file (Shapefile, GeoPackage, GeoJSON). | Required when `add_admin = true` or when any base entity lies outside active tehsils, so missing `state`/`district`/`tehsil` columns can be filled via polygon intersection. Must expose columns `STATE`, `District`, `TEHSIL`, and `geom`. |

---

### DuckDB Settings

* **Required?** **Optional (safe defaults provided).** Automatically applied on every DuckDB connection created via `init_duckdb()` (`src/conversion/helpers/duckdb_funcs.py`). Override these to match your container or host RAM/CPU limits.
* **Responsible for:** Governing DuckDB's resource budget and out-of-core disk spilling during heavy spatial operations — base layer `ST_Read` and `ST_Hilbert` sorting, super-layer joins, `TEHSIL_BOUNDS` polygon intersections, static GeoParquet `COPY`, and `/standardise`.

| Variable | Default | Description | Why it exists |
|---|---|---|---|
| `DUCKDB_MEMORY_LIMIT` | `"12GB"` | Maximum memory DuckDB may allocate during spatial joins, Hilbert sorting, and Parquet `COPY`. | Prevents DuckDB from consuming all host/container RAM and triggering the Linux OOM killer alongside Polars and RQ workers. |
| `DUCKDB_THREADS` | `4` | Number of worker threads DuckDB may spawn. | Balances parallel query throughput against CPU contention when multiple RQ workers share a host. |
| `DUCKDB_TEMP_DIR` | `"/tmp/duckdb_spill"` | Base directory prefix for DuckDB disk spilling (each connection appends a unique 8-char suffix). | Allows out-of-core execution of massive pan-India sorts (`ORDER BY ST_Hilbert(geom)`) and joins when working sets exceed `DUCKDB_MEMORY_LIMIT`. Unique suffixes prevent concurrent jobs from colliding. |

---

### Parquet Output Settings

* **Required?** **Optional (defaults to `15`).** Used automatically whenever Parquet files are written.
* **Responsible for:** Controlling the ZSTD compression level applied consistently across intermediate layer/merged Parquet sinks, `meta` worker slices, base layer conversions, PyArrow metadata/Bloom-filter rewrites, and final `static`, `annual`, and `sub-annual` outputs.

| Variable | Default | Description | Why it exists |
|---|---|---|---|
| `PARQUET_COMPRESSION_LEVEL` | `15` | ZSTD compression level applied across intermediate and final Parquet writes (DuckDB default is 3; ZSTD supports up to 22). | Level 15 substantially shrinks storage size and S3 egress bandwidth for repetitive administrative strings and WKB coordinates without incurring the extreme write-time penalty of levels 19–22. |

> [!TIP]
> Row group sizes (`row_group_size`) and Hive partition columns (`partition_by`) are no longer global settings — they are configured per output dataset (`static`, `annual`, `sub_annual`) inside the TOML descriptor's `[converted_files.*]` tables or in `StandardiseRequest`. Defaults are `22000` for `static` (wide geometry rows) and `280000` for `annual` / `sub_annual` (narrow scalar time-series rows).

---

### Debugging / Development

* **Required?** **No (defaults to `None`).** Leave unset in production so all version-filtered tehsils are processed.
* **Responsible for:** Limiting pipeline scope during local development and smoke testing (`src/conversion/algos.py`).

| Variable | Default | Description | Why it exists |
|---|---|---|---|
| `TEST_LIMIT_TEHSILS` | `None` | Optional integer cap on the number of filtered tehsils processed per pipeline run. | Lets developers run end-to-end smoke tests locally in seconds instead of queuing thousands of pan-India WFS requests. |
