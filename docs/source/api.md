# FastAPI Endpoints

The `cs-geodata` FastAPI service (`main.py`, routers under `src/routers/`) exposes five endpoints for health diagnostics, asynchronous pipeline submission, and job status polling.

Interactive OpenAPI (Swagger) documentation is also served automatically at `/docs` when the app is running.

---

## Health & Monitoring Endpoints

### `GET /`

Health check that verifies the Redis connection and confirms at least one RQ worker is registered for every queue (`layers`, `base`, `meta`).

* **Parameters**: None.
* **Why check per-queue workers?** A single `app` container without running `workers` will still accept requests, so `GET /` catches misconfigured or disconnected workers before submitting jobs.
* **Responses**:
  * Healthy (`"status": "ok"`):
    ```json
    {
      "status": "ok",
      "message": "All systems connected! Layers workers: 1 Base workers: 1 Meta workers: 1"
    }
    ```
  * Unhealthy (`"status": "error"`):
    ```json
    {
      "status": "error",
      "message": "No workers running for queues: layers, base, meta"
    }
    ```
    or `"Redis connection or worker status check failed"` if `client.ping()` fails.

---

### `GET /api/v1/status`

Check the status of any background RQ job across the `layers`, `base`, and `meta` queues (`src/work/work_queue.py`).

* **Query Parameters**:
  * `task_id` (`string`, **required**): The RQ job ID returned by any `POST` endpoint.
* **Responses**:
  ```json
  { "status": "finished" }
  ```
  Possible `status` values:
  * `"queued"` — waiting in Redis for an available worker.
  * `"started"` — currently executing on a worker.
  * `"finished"` — completed successfully.
  * `"failed"` — raised an unhandled exception (check `logs/workers.logs` or container logs for details).
  * `"not found"` — no job with `task_id` exists in `layers`, `base`, or `meta`.

---

## Vector Processing Endpoints

### `POST /api/v1/vector/layers`

Submit a full descriptor-driven conversion and merge job onto the `layers` queue (`ConversionRequest`).

* **Request Body (`application/json`)**:

  | Field | Type | Required | Description |
  |---|---|---|---|
  | `descriptor_url` | `string` | Yes | URL or path to the TOML descriptor file (`s3://...`, `https://...`, GitHub raw URL, or worker-accessible local path). |
  | `output_path` | `string` | Yes | Destination directory path or `s3://` URI where `static`, `annual`, `sub-annual`, and `metadata.json` will be written. |

* **Example Request**:
  ```json
  {
    "descriptor_url": "https://raw.githubusercontent.com/org/repo/main/descriptors/mws.toml",
    "output_path": "s3://my-bucket/outputs/mws/"
  }
  ```

* **Response**:
  ```json
  {
    "task_id": "7f3c8e90-1a2b-4c5d-8e9f-0123456789ab",
    "status": "QUEUED"
  }
  ```

---

### `POST /api/v1/vector/create_base_cache`

Submit a standalone job onto the `base` queue (`BaseLayers`) to convert a raw base geometry file (GeoJSON, Shapefile, GeoPackage, etc.) into a Hilbert-sorted ZSTD Parquet file, optionally enriched with a super-layer region via centroid-in-polygon join.

* **Why pre-cache the base layer?** Converting and Hilbert-sorting pan-India geometry layers (millions of polygons) can take significant time. Caching it once allows multiple downstream `POST /api/v1/vector/layers` runs to `scan_parquet` the base layer immediately without re-running DuckDB `ST_Read` and `ST_Hilbert`.

* **Request Body (`application/json`)**:

  | Field | Type | Required | Default | Description |
  |---|---|---|---|---|
  | `base_layer_source` | `string` | Yes | — | Local path, HTTPS URL, or `s3://` URI to the raw base vector file. Must contain a `geom` column. |
  | `output_path` | `string` | Yes | — | Destination file path or `s3://` URI for the output Parquet file (e.g. `s3://my-bucket/base_converted/mws_basins.parquet`). |
  | `super_layer_source` | `string \| null` | No | `null` | Optional path or `s3://` URI to a polygon boundary file (e.g. river basins) for hierarchical partitioning. |
  | `super_field` | `string \| null` | No | `null` | Column name inside `super_layer_source` to assign to each base entity via centroid-in-polygon join. Both `super_layer_source` and `super_field` must be set to enable enrichment. |

* **Example Request**:
  ```json
  {
    "base_layer_source": "s3://my-bucket/raw/mws_pan_india.gpkg",
    "output_path": "s3://my-bucket/base_converted/mws_basins.parquet",
    "super_layer_source": "s3://my-bucket/raw/basins.geojson",
    "super_field": "ba_name"
  }
  ```

* **Response**:
  ```json
  {
    "task_id": "2c91a4d0-6f7b-4111-9a22-abcdef012345",
    "status": "QUEUED"
  }
  ```
  *(Returns `{}` if enqueueing fails.)*

---

### `POST /api/v1/vector/standardise`

Submit a job onto the `layers` queue (`StandardiseRequest`) to apply `cs-geodata` cloud-native conventions directly to **pre-existing** Parquet files, bypassing GeoServer WFS downloads and multi-layer joins.

Applied conventions:
1. Spatial Hilbert sorting on `static_input`, plus `h_index` propagation so `annual_input` / `sub_annual_input` rows match the exact spatial ordering of `static`.
2. GeoParquet `1.1.0` metadata upgrade and `bbox` covering struct column.
3. PyArrow Bloom filters on `key`, `"id"` columns, and high-cardinality ($\ge 30\%$) string columns.
4. Configurable Hive partitioning and per-layer row group sizes via `converted_files`.
5. `data_N.parquet` filename normalization and `metadata.json` generation.

* **Request Body (`application/json`)**:

  | Field | Type | Required | Default | Description |
  |---|---|---|---|---|
  | `static_input` | `string` | Yes | — | Path or `s3://` URI to the pre-existing static GeoParquet file/glob. |
  | `annual_input` | `string \| null` | No | `null` | Optional path to pre-existing annual Parquet file/glob. |
  | `sub_annual_input` | `string \| null` | No | `null` | Optional path to pre-existing sub-annual Parquet file/glob. |
  | `output_path` | `string` | Yes | — | Destination directory for standardised outputs and `metadata.json`. *(Note: when temporal inputs are provided, use a local `output_path` as the temporal Bloom filter pass operates on local files.)* |
  | `key` | `string \| null` | Conditional | `null` | Entity primary key column (e.g. `"mws_id"`). **Required** whenever `annual_input` or `sub_annual_input` is provided (used to join `h_index` and build Bloom filters). |
  | `converted_files` | `ConvertedFilesConfig \| null` | No | Defaults (`22000` / `280000`) | Nested partition and row-group-size settings for `static`, `annual`, and `sub_annual`. |

  `converted_files` sub-object schema:
  * `static`: `{ "partition_by": list[str] | null, "row_group_size": int }` (default `null`, `22000`)
  * `annual`: `{ "partition_by": list[str] | null, "row_group_size": int }` (default `null`, `280000`)
  * `sub_annual`: `{ "partition_by": list[str] | null, "row_group_size": int }` (default `null`, `280000`)

* **Example Request**:
  ```json
  {
    "static_input": "/data/raw/mws_static.parquet",
    "annual_input": "/data/raw/mws_annual.parquet",
    "sub_annual_input": "/data/raw/mws_sub_annual.parquet",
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
  }
  ```

* **Response**:
  ```json
  {
    "task_id": "9a8b7c6d-5e4f-3a2b-1c0d-ef9876543210",
    "status": "QUEUED"
  }
  ```
