# Getting Started

This guide explains how to get the `cs-geodata` service running locally for production-like testing or active development.

## Prerequisites

* **Docker** and **Docker Compose** (recommended for running the full Redis + RQ workers + FastAPI stack)
* **[uv](https://docs.astral.sh/uv/)** (if running Python processes or building documentation outside Docker)

## Running Locally with Docker Compose

1. Create a `.env` file in the repository root. Both the `app` and `workers` services in `compose.yaml` require `.env` (`env_file: - .env`) at startup. See [Configuration & Settings](settings.md) for all supported variables.

   For a minimal local setup without S3, an empty or minimal `.env` is enough to start the stack:

   ```bash
   touch .env
   ```

   Note that inside Docker Compose, `REDIS_HOST` should resolve to the `redis` service name (`REDIS_HOST=redis`), whereas running outside Docker uses the default `localhost`.

2. Spin up the application stack:

   ```bash
   docker compose up -d --build
   ```

   This starts three services:
   * `redis`: The Redis message broker (with persistent volume `redis-data` and a `redis-cli ping` healthcheck).
   * `workers`: Background RQ worker processes (`workers.py`) listening on the `layers`, `base`, and `meta` queues.
   * `app`: The FastAPI application (`main.py`), mapped from container port `80` to host `http://localhost:8000`.

3. Verify that Redis and all queues have active workers:

   ```bash
   curl http://localhost:8000/
   ```

   When healthy, it returns `"status": "ok"` with worker counts per queue. You can also explore interactive API docs at `http://localhost:8000/docs`.

## Development Setup

`compose.yaml` is configured with Docker Compose `watch` enabled:
* **`app`**: Changes to Python files automatically sync and restart the container; changes to `pyproject.toml` trigger a rebuild.
* **`workers`**: Changes to files in the repository trigger a container rebuild so worker code stays in sync with enqueued job signatures.

If you are running outside of Docker for local development (for example, running `uvicorn main:app` and `uv run workers.py` directly against a local Redis instance), install dependencies using `uv`:

```bash
uv sync --all-groups
```

*Why `uv`?* `pyproject.toml` defines `dev` and `docs` using PEP 735 `[dependency-groups]` rather than `[project.optional-dependencies]`, and `uv.lock` pins exact versions across DuckDB, Polars, `polars-st`, and PyArrow. Using `uv sync` guarantees an identical environment to the Docker images.

## Building the Documentation Locally

To build the Sphinx HTML documentation locally:

```bash
uv run --group docs make -C docs html
```

The generated site will be written to `docs/build/html/index.html`.
