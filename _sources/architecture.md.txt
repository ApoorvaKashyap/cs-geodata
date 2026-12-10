# Architecture

`cs-geodata` is designed as an asynchronous, queue-backed pipeline for transforming large-scale, fragmented geospatial datasets into cloud-native GeoParquet and Parquet files.

## Design Rationale (Why This Architecture?)

1. **Asynchronous Queue Instead of Synchronous HTTP**: Pan-India vector conversions fetch hundreds or thousands of tehsil WFS slices and join millions of polygons (for example, ~15.9M microwatersheds), taking minutes to hours. Offloading work to RQ lets FastAPI return a `task_id` immediately without HTTP gateway timeouts and supports a 24-hour (`86400s`) job timeout.
2. **Distributed Fan-Out for WFS Parsing (`meta` queue)**: Parsing GeoJSON with GDAL/pyogrio is CPU- and memory-intensive. Instead of downloading and parsing every tehsil sequentially in the orchestrator process, `meta` workers download GeoJSON, clean/scale columns, and write ZSTD Parquet slices in parallel. The orchestrator then runs a single lazy `pl.scan_parquet` glob over those files with minimal RAM overhead.
3. **Hybrid Engine (DuckDB + Polars + PyArrow)**: Each tool is used where it excels:
   * **DuckDB (`spatial`, `httpfs`, `aws`)**: Out-of-core `ST_Read`, `ST_Hilbert` spatial sorting, `ST_Intersects` / `ST_Within` spatial joins, and partitioned GeoParquet `COPY`.
   * **Polars & `polars-st`**: Streaming lazy column cleaning, JSON unnesting, multi-layer left joins, and wide-to-long temporal melting.
   * **PyArrow**: Row-group-by-row-group streaming rewrites to inject GeoParquet `1.1.0` `covering.bbox` metadata and Parquet Bloom filters (which DuckDB and Polars `sink_parquet` do not expose natively).

## Components

### 1. Web Application (FastAPI — `main.py`)
Serves the REST endpoints (`/`, `/api/v1/status`, `/api/v1/vector/layers`, `/api/v1/vector/create_base_cache`, `/api/v1/vector/standardise`), validates request payloads via Pydantic models, enqueues jobs onto Redis, and checks cluster health.

### 2. Task Queue (RQ & Redis — `src/work/work_queue.py`)
* **Redis** stores job payloads, worker heartbeats, and job statuses.
* **Three named RQ queues** isolate workloads and provide per-stage observability in `GET /`:
  * `layers`: Main pipeline orchestration (`layer_conversion`) and standalone Parquet standardisation (`standardise_conversion`).
  * `base`: Standalone base layer conversion and Hilbert-sorting (`convert_base`).
  * `meta`: Fan-out per-tehsil GeoJSON download and Parquet conversion tasks (`download_and_convert_geojson`), spawned dynamically by `layers` jobs.

### 3. Workers (`workers.py`)
Containerized RQ worker processes listening on `["layers", "base", "meta"]` in priority order. You can scale `workers` horizontally in Docker Compose to parallelize `meta` WFS fetches across tehsils.

*(Note: Because `meta` workers write intermediate `{layer}_{district}_{tehsil}.parquet` files to `TEMP_PATH` for the `layers` orchestrator to scan, all workers handling a single job must share the same `TEMP_PATH` filesystem or volume.)*

### 4. Storage (`s3fs` / `fsspec` / Local)
Inputs (descriptors, version CSVs, base layers, super-layers, tehsil bounds) and outputs (static GeoParquet, temporal Parquet, `metadata.json`) support both local filesystem paths and `s3://` URIs.

## System Diagram

```{mermaid}
graph TB
    Client(["Client"])

    subgraph API ["FastAPI (app)"]
        EP_layers["POST /api/v1/vector/layers"]
        EP_base["POST /api/v1/vector/create_base_cache"]
        EP_std["POST /api/v1/vector/standardise"]
        EP_status["GET /api/v1/status"]
    end

    subgraph Redis ["Redis"]
        Q_layers[("layers queue")]
        Q_base[("base queue")]
        Q_meta[("meta queue")]
    end

    subgraph Workers ["Workers (RQ)"]
        W_layers["Layer / Standardise Worker<br/>run_pipeline() · run_standardise()"]
        W_base["Base Worker<br/>convert_base()"]
        W_meta["Meta Workers<br/>download_and_convert_geojson()<br/>× N tehsils"]
    end

    Storage[("S3 / Local Storage<br/>Descriptors · Base layers<br/>Temp Parquets · Output")]
    GeoServer["GeoServer<br/>WFS Endpoints"]

    Client -->|"POST descriptor_url + output_path"| EP_layers
    Client -->|"POST base_layer_source"| EP_base
    Client -->|"POST static/annual/sub_annual inputs"| EP_std
    Client -->|"GET task_id"| EP_status

    EP_layers -->|"enqueue job"| Q_layers
    EP_std -->|"enqueue job"| Q_layers
    EP_base -->|"enqueue job"| Q_base
    EP_status -->|"check layers -> base -> meta"| Redis

    Q_layers --> W_layers
    Q_base --> W_base

    W_layers -->|"fetch TOML descriptor"| Storage
    W_layers -->|"read/convert base Parquet"| Storage
    W_layers -->|"enqueue 1 job per layer per tehsil"| Q_meta
    Q_meta --> W_meta
    W_meta -->|"WFS GeoJSON fetch"| GeoServer
    W_meta -->|"write temp Parquet"| Storage
    W_layers -->|"scan temp Parquets"| Storage
    W_layers -->|"write GeoParquet + temporal + metadata.json"| Storage

    W_base -->|"read source file"| Storage
    W_base -->|"write Hilbert-sorted base Parquet"| Storage
```
