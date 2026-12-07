# Data Checks and Cleaning

`cs-geodata` applies a structured series of cleaning, normalization, and classification steps (implemented in `src/conversion/helpers/cleaners.py`) so heterogeneous GeoServer WFS layers can be safely merged and exported into unified Parquet schemas.

## Execution Order

Unlike naive single-pass cleaning, transformations are split across the pipeline stages where they are cheapest and safest:

1. **Scheduling (`scheduler.py`)**: `clean_label` turns human-readable state, district, and tehsil names from the version CSV into URL-safe GeoServer slugs.
2. **Per-Tehsil Worker (`download_and_convert_geojson` in `api.py`) & Base Prep (`run_pipeline`)**: `rename_and_drop` (which also lowercases all column names) and `apply_scaling` run immediately upon ingesting raw GeoJSON or base files, reducing data volume before writing intermediate Parquet files.
3. **Orchestrator Layer Post-Processing (`run_pipeline` in `algos.py`)**: After all tehsil slices for a layer are scanned lazily, `split_cols`, `unnest_json_cols`, and `prefix_cols` run in order before sinking each layer to a temporary Parquet.
4. **Merge & Admin Fill (`merge.py`, `geojoin.py`)**: Layers are left-joined onto the base on `entity_key`, and missing admin metadata is filled via `TEHSIL_BOUNDS`.
5. **Final Output Split (`_write_split_parquets`)**: `classify_columns` routes every column into `static`, `sub-annual`, or `annual` buckets (or drops derived `"net"` columns).

```{mermaid}
flowchart TD
    CSV[Version CSV] --> CL[clean_label: URL slugs]
    CL --> WFS[GeoServer WFS GeoJSON]
    WFS --> RD[rename_and_drop + lowercase]
    RD --> AS[apply_scaling]
    AS --> SC[split_cols: min/max ranges]
    SC --> UJ[unnest_json_cols: JSON dicts]
    UJ --> PC[prefix_cols: 2-char layer prefix]
    PC --> MG[merge_all_layers + admin fill]
    MG --> CC[classify_columns]
    CC --> Out[static / annual / sub-annual Parquet]
```

---

## 1. Label Normalization (`clean_label`)
* **Process**: Converts a location string to lowercase, collapses any run of non-alphanumeric characters (`[^a-z0-9]+`) to a single underscore (`_`), and strips leading/trailing underscores.
* **Example**: `"Raipur District"` → `"raipur_district"`, `"North-East Delhi"` → `"north_east_delhi"`.
* **Why**: GeoServer layer `typeName` identifiers use underscore-separated lowercase slugs, whereas version manifests store display names with spaces, hyphens, and mixed case.

*(Note: `clean_tehsils` also exists in `cleaners.py` for legacy nested JSON responses from the old CoREStack API and is unused under CSV-manifest ingestion.)*

## 2. Column Renaming, Dropping & Lowercasing (`rename_and_drop`)
* **Process**:
  * `expand_drop_globs` drops exact names or `fnmatch` glob patterns (`*`, `?`), matched case-insensitively.
  * `expand_rename_globs` renames exact names (case-insensitively) or single-`*` glob patterns (e.g. `k_*` → `kharif_*`).
  * All remaining column names are converted to **lowercase** (`pl.all().name.to_lowercase()`).
* **Why**: Different tehsil WFS exports frequently have inconsistent casing (`MWS_ID` vs `mws_id`) or legacy abbreviations (`k_2019` vs `kharif_2019`). Lowercasing immediately after renaming prevents subtle case-sensitivity bugs in `merge_all_layers` and `classify_columns`.

## 3. Numeric Scaling (`apply_scaling`)
* **Process**: Matches column names case-insensitively against glob patterns (`*`, `?`) in the layer's `scale` table, casts matching columns to `Float64`, and multiplies by the configured factor.
* **Why**: Standardizes measurement units across layers (e.g. multiplying `area_*` in $\text{m}^2$ by `0.0001` to convert to hectares) right at ingestion so downstream datasets share consistent units.

## 4. Range Splitting (`split_cols`)
* **Process**: Scans `String` columns for range or unit-suffixed patterns (e.g. `"30 - 200"`, `"2160 to 4752"`, `"upto 50"`, `"12.5%"`). For any matching column, it strips word prefixes, `%`, and whitespace, normalizes `"to"` to `"-"`, drops the original string column, and generates two `Float64` columns:
  * `{column_name}_min`
  * `{column_name}_max` (if only a single bound exists, e.g. `"upto 50"`, both `_min` and `_max` receive `50.0`).
* **Why**: Analytics engines and Parquet column statistics cannot perform numeric range queries (`>=`, `<=`, `AVG`) on free-text strings like `"30 - 200"`.

## 5. JSON Unnesting (`unnest_json_cols`)
* **Process**: Identifies `String` columns matching a letter-starting prefix + year/date suffix (e.g. `dw_2019_2020`, `ci_2023-04-01`), sniffs the JSON keys and types (`Float64` for `int`/`float`, `String` otherwise) from the first non-null row, decodes the JSON struct, and extracts each key into `{prefix}{key.lower()}_{suffix}`, dropping the original JSON column.
* **Example**: `dw_2019_2020` containing `{"DeltaG": 10.0}` becomes `dw_deltag_2019_2020` (`Float64`).
* **Why**: Unnesting serialized JSON payloads into typed Parquet columns enables columnar compression, zero-parse SQL queries, and automatic temporal classification by suffix. *(The prefix regex explicitly requires starting with a letter so bare year columns like `2019_2020` are not misparsed.)*

## 6. Column Prefixing (`prefix_cols` / `get_layer_prefix`)
* **Process**: Derives a short prefix from the layer's `name` and prepends it to every column not in `COMMON_COLS` (`mws_id`, `geometry`, `tehsil`, `district`, `state`, `area_in_ha`) or `request.key`:
  * Underscore-separated (`annual_balance`) → first letter of first two words + `_` (`ab_`).
  * Hyphen-separated (`water-balance`) → first letter of first two words + `_` (`wb_`).
  * Single word (`aquifer`, `terrain`) → first two letters + `_` (`aq_`, `te_`).
* **Why**: Multiple WFS attribute layers often expose identically named fields (e.g. `area`, `status`, `value_2023`). Prefixing guarantees unique, traceable column names before `merge_all_layers` joins them together.

## 7. Temporal Column Classification (`classify_columns`)
* **Process**: Evaluates every column in the merged frame in strict order:
  1. **`COMMON_COLS` + `entity_key`** → `static`.
  2. **Contains substring `"net"`** → **dropped** entirely (derived net metrics are excluded from raw exports).
  3. **Ends with date (`\d{1,4}-\d{1,2}-\d{1,4}$`)** → `sub-annual`.
  4. **Ends with year or year-range (`(\d{4}[_-]\d{4}|\d{4})$`)** → `annual`.
  5. **All remaining columns** (including `super_field` and non-temporal attributes) → `static`.
* **Why**: Separating `static`, `annual`, and `sub-annual` data avoids repeating large WKB polygon geometries across every year or fortnight row, cuts storage size dramatically, and lets downstream consumers query time-series tables in tidy long format (`date`, `year`, variable columns).
