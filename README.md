# 311 Analytics Platform

A Databricks pipeline that ingests, cleans, and models municipal 311 service
request data (NYC 311 "Service Requests from 2020 to Present") using a
medallion (Bronze → Silver → Gold) architecture on Delta Lake and Unity
Catalog.

## Architecture

### Bronze — raw ingestion
[`notebooks/bronze/00_bronze_ingestion.py`](notebooks/bronze/00_bronze_ingestion.py)

Reads the raw 311 CSV from a Unity Catalog Volume
(`/Volumes/dc_311_analytics/bronze/source_files/`), inspects schema and
null counts, normalizes column names to snake_case, renames a handful of
source columns to clearer names (e.g. `unique_key` → `request_id`), and
writes the result as a managed Delta table with ingestion metadata columns
(`_ingested_at`, `_source_file`, `_ingestion_date`).

- **Output:** `dc_311_analytics.bronze.service_requests_raw`

### Silver — cleaning, deduplication, enrichment
[`notebooks/silver/01_silver_transformations.py`](notebooks/silver/01_silver_transformations.py)

- Standardizes string fields (trim/case), casts lat/long to `double`,
  extracts 5-digit ZIP codes.
- Parses four raw date strings into proper timestamps (`created_ts`,
  `closed_ts`, `due_ts`, `resolution_updated_ts`).
- Derives calendar features (year, month, day name, hour, weekend flag),
  resolution time (hours/days), open/closed flags, request age buckets,
  and SLA flags (available / met / overdue) from `due_ts` vs `closed_ts`.
- Validates coordinates against a NYC bounding box (`valid_location_flag`).
- Deduplicates by `request_id` using a window function that keeps the most
  recently updated record per ID.
- Splits records into valid vs. **quarantined** (missing ID, missing
  created timestamp, or negative resolution time), tagging each
  quarantined row with a `quarantine_reason`.

- **Outputs:** `dc_311_analytics.silver.service_requests`,
  `dc_311_analytics.silver.service_requests_quarantine`

### Data Quality
[`notebooks/data_quality/02_data_quality.py`](notebooks/data_quality/02_data_quality.py)

Computes a set of quality metrics (row counts, null request IDs, duplicate
request IDs, null timestamps, negative resolution times, invalid
locations, open/closed counts), appends them to a monitoring table, and
then runs **hard `assert` checks** that halt the notebook/job if the
Silver table contains null request IDs, duplicate request IDs, null
created timestamps, negative resolution times, **or if the row count has
dropped more than 20% compared to the most recent prior run**.

The row-count-drop check compares this run's Silver row count against the
last `silver_row_count` recorded in the monitoring table (read before this
run's own row is appended, so it's genuinely the prior run's value). Since
`04_gold_fact_table.py` builds the fact table directly from Silver with no
further row filtering, this Silver-layer count is an exact predictor of
the Gold fact table's row count — checking it here fails the job before
the Gold layer runs, rather than after. On the very first run (no prior
row in the monitoring table), the check is skipped and logged as the
baseline run.

- **Output:** `dc_311_analytics.monitoring.data_quality_results`

### Gold — dimensional model
[`notebooks/gold/03_gold_dimensions.py`](notebooks/gold/03_gold_dimensions.py),
[`04_gold_fact_table.py`](notebooks/gold/04_gold_fact_table.py),
[`05_gold_aggregations.py`](notebooks/gold/05_gold_aggregations.py),
[`06_gold_reporting_layer.py`](notebooks/gold/06_gold_reporting_layer.py)

- **Dimensions** (`03`): `dim_agency`, `dim_problem`, `dim_location`,
  `dim_date` — each deduplicated with a deterministic `xxhash64`-derived
  surrogate key (an integer `yyyyMMdd` key for `dim_date`).
- **Fact table** (`04`): `fact_service_requests` — one row per valid
  service request, joined to the dimension keys (with left-anti-join
  checks beforehand to catch any orphaned keys), carrying resolution
  metrics, SLA/status flags, and a `request_count` measure.
- **Pre-aggregated rollups** (`05`): `agency_daily_performance`,
  `problem_performance`, `backlog_by_age`, `hourly_request_patterns`,
  `location_performance` — grouped aggregates (counts, avg/median/p90
  resolution time, SLA compliance rate) built directly from the fact
  table.
- **Reporting tables** (`06`): `request_detail_reporting`,
  `executive_summary_reporting`, `problem_performance_reporting`,
  `backlog_reporting`, `location_reporting`, `hourly_reporting` — these
  join the fact table and rollups back to the dimensions to produce
  flattened, human-readable Delta tables, followed by row-count and
  duplicate/orphan-join validation checks.

### Semantic layer — SQL views
[`sql/semantic_layer_views.sql`](sql/semantic_layer_views.sql)

A thin `CREATE OR REPLACE VIEW` wrapper (`vw_request_detail_reporting`,
`vw_executive_summary_reporting`, `vw_problem_performance_reporting`,
`vw_backlog_reporting`, `vw_location_reporting`, `vw_hourly_reporting`)
around each of the six Gold reporting tables above, giving BI tools a
stable, queryable interface that doesn't change even if the underlying
materialized tables are rebuilt.

## Unity Catalog structure

```
dc_311_analytics (catalog)
├── bronze
│   └── service_requests_raw
├── silver
│   ├── service_requests
│   └── service_requests_quarantine
├── gold
│   ├── dim_agency, dim_problem, dim_location, dim_date
│   ├── fact_service_requests
│   ├── agency_daily_performance, problem_performance,
│   │   backlog_by_age, hourly_request_patterns, location_performance
│   └── request_detail_reporting, executive_summary_reporting,
│       problem_performance_reporting, backlog_reporting,
│       location_reporting, hourly_reporting
└── monitoring
    └── data_quality_results
```

Raw source files are read from a Unity Catalog **Volume**
(`dc_311_analytics.bronze.source_files`) rather than external/DBFS storage.

## Orchestration

[`workflows/311_pipeline_job.json`](workflows/311_pipeline_job.json) is the
Databricks Workflow (job) definition exported from the workspace UI. It
runs the seven notebooks as a linear task DAG, each task gated on the
previous one succeeding (`run_if: ALL_SUCCESS`):

```
00_bronze_ingestion
        │
        ▼
01_silver_transformations
        │
        ▼
02_data_quality            (row-count-drop gate + hard assertions live here)
        │
        ▼
03_gold_dimensions
        │
        ▼
04_gold_fact_table
        │
        ▼
05_gold_aggregations
        │
        ▼
06_gold_reporting_layer
```

The job is triggered automatically whenever
`dc_311_analytics.bronze.service_requests_raw` is updated (a `table_update`
trigger, not a fixed schedule), with `max_concurrent_runs: 1` to prevent
overlapping runs.

> **Note:** the job JSON's last task (`06_gold_reporting_layer`) still
> points its `notebook_path` at the workspace notebook's original name,
> `.../06_dashboard_views` — this repo's file was renamed (see Task 1
> above), but the live notebook in the Databricks workspace was not. If
> the workspace notebook is renamed to match, this job's `notebook_path`
> will need to be updated too, or the task will fail to find it.

## Tech stack

- **Databricks** (notebooks, Unity Catalog, Workflows)
- **PySpark** — all transformation logic (DataFrame API + Spark SQL)
- **Delta Lake** — managed table format for every layer
- **Unity Catalog** — catalog/schema/table governance and Volume-based
  raw file storage

## How to run

1. Ensure a Unity Catalog catalog named `dc_311_analytics` exists (or
   update the catalog name throughout the notebooks) with a Volume at
   `dc_311_analytics/bronze/source_files` containing the source 311 CSV.
2. Attach each notebook to a cluster with Unity Catalog access and run in
   order:
   `00_bronze_ingestion` → `01_silver_transformations` →
   `02_data_quality` → `03_gold_dimensions` → `04_gold_fact_table` →
   `05_gold_aggregations` → `06_gold_reporting_layer`.
3. `02_data_quality` will raise an `AssertionError` (halting execution) if
   the Silver table fails any of its hard checks — see the Data Quality
   section above.
4. After `06_gold_reporting_layer` completes, run
   [`sql/semantic_layer_views.sql`](sql/semantic_layer_views.sql) (e.g. via
   a Databricks SQL notebook or the SQL editor) to (re)create the semantic
   view layer on top of the reporting tables.

## Example Output

> **Illustrative example — not live output.** The credentials available in
> this environment don't have SQL warehouse or cluster access (only
> workspace-file scope), so these rows were not pulled from a live query —
> they're a hand-built illustration of `agency_daily_performance`'s shape
> and columns, meant to show what the table looks like, not real 311 data.

`dc_311_analytics.gold.agency_daily_performance` — one row per
agency/day, keyed by the surrogate `date_key` (`yyyyMMdd`) and `agency_key`
(a deterministic `xxhash64` hash, not human-readable on its own; join to
`dim_agency`/`dim_date`, or query `executive_summary_reporting` /
`vw_executive_summary_reporting`, for readable agency names and dates):

| date_key | agency_key   | requests_received | open_requests | closed_requests | overdue_open_requests | avg_resolution_hours | sla_compliance_rate |
|----------|--------------|-------------------:|---------------:|------------------:|------------------------:|-----------------------:|----------------------:|
| 20260810 | 4821093654   | 312                | 48             | 264                | 11                       | 26.4                    | 0.87                   |
| 20260810 | 7734018221   | 198                | 22             | 176                | 5                        | 14.1                    | 0.93                   |
| 20260810 | 2915773840   | 87                 | 15             | 72                 | 6                        | 41.8                    | 0.71                   |
| 20260811 | 4821093654   | 289                | 51             | 238                | 14                       | 28.9                    | 0.84                   |
| 20260811 | 7734018221   | 205                | 19             | 186                | 3                        | 13.6                    | 0.95                   |
| 20260811 | 1103894477   | 54                 | 9              | 45                 | 2                        | 19.2                    | 0.90                   |

## Running Tests

[`tests/`](tests/) covers the core Silver-layer business logic — the
deduplication window function, the SLA availability/met/overdue flags,
and the valid/quarantine split in
[`notebooks/silver/01_silver_transformations.py`](notebooks/silver/01_silver_transformations.py)
— using a local PySpark session, no Databricks cluster required. Since
that notebook depends on the Databricks-injected `spark` global and reads
Unity Catalog tables directly, it can't be imported as-is; each test file
instead reproduces the exact logic under test against small, known
input/output DataFrames.

```bash
pip install -r requirements-dev.txt
pytest tests/ -v
```

Requires a JVM on `PATH` (PySpark starts a local Spark session) — no
cluster or Databricks credentials needed. Verified locally with
PySpark 4.2.0 / pytest 9.1.1 on OpenJDK 25.

