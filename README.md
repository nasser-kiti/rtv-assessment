## RTV Longitudinal Survey Pipeline (Databricks + dbt + Airflow)

An end-to-end pipeline that takes Raising The Village's three-wave SurveyCTO household cohort (Baseline, Year 1, Year 2) from raw CSV exports to a tested, dimensional **Gold layer on Databricks Unity Catalog**. It also includes a dashboard for field operations and program monitoring. **dbt** handles transformation and testing, **Apache Airflow** handles orchestration, and Bronze lands as **append-only Delta tables**.

### Table of Contents

- [RTV Longitudinal Survey Pipeline (Databricks + dbt + Airflow)](#rtv-longitudinal-survey-pipeline-databricks--dbt--airflow)
  - [Table of Contents](#table-of-contents)
  - [Project Overview](#project-overview)
  - [Project Requirements](#project-requirements)
    - [Objective](#objective)
    - [Business Rules](#business-rules)
    - [Specifications](#specifications)
  - [Data Architecture](#data-architecture)
    - [Technology Stack](#technology-stack)
  - [Getting Started](#getting-started)
    - [Prerequisites](#prerequisites)
    - [Setup Steps](#setup-steps)
  - [Data Loading Pipeline](#data-loading-pipeline)
    - [Bronze (raw, immutable)](#bronze-raw-immutable)
    - [Silver (conformed)](#silver-conformed)
    - [Gold (dimensional)](#gold-dimensional)
  - [Orchestration](#orchestration)
  - [Dashboard](#dashboard)
  - [Data Quality Checks](#data-quality-checks)
  - [Repository Layout](#repository-layout)
  - [Troubleshooting](#troubleshooting)

Further reading: [ARCHITECTURE.md](ARCHITECTURE.md) (design rationale, grains, dedup, metrics) · [docs/DATA_QUALITY.md](docs/DATA_QUALITY.md) (profiling findings) · [SUBMISSION.md](SUBMISSION.md)

---

### Project Overview

This project involves:

- **Data Architecture**: a Medallion architecture (Bronze, Silver, Gold) on Databricks Unity Catalog, with a catalog per environment (`rtv`) and a schema per layer.
- **Ingestion**: a repeatable, idempotent load of all three exports. Every source column is preserved as text, and each row carries `ingested_at`, `source_file`, `survey_cycle`, `row_hash` and `ingest_id`. Files land in a UC Volume and are loaded with `COPY INTO`.
- **Schema management**: 4,500–6,700 columns per export with different schemas per cycle. Headers are mapped to Delta-safe names with a stored column map. One config-driven dbt macro conforms all cycles, and a drift test fails loudly if a field disappears.
- **Transformation (ELT)**: dbt models on Databricks SQL, covering a conformed Silver layer, within-cycle deduplication with documented tie-breakers, and a Gold star schema with reporting tables.
- **Data Quality**: 60 dbt tests that gate every layer (generic, singular, reconciliation and warn-level monitoring tests), plus 11 Python unit tests.
- **Orchestration**: one Airflow DAG and one CLI (`rtv-pipeline all`) that run Bronze, Silver, Gold, tests and the quality report in dependency order.
- **Dashboard**: Streamlit on the Gold tables, deployable as a Databricks App.

### Project Requirements

#### Objective

Enable RTV to track household survey progress and field operations over time across the three survey cycles. That requires one defensible household grain, consistent geography, and metrics whose formulas and denominators are written down.

#### Business Rules

- **Household identifier**: `hhid_2`, upper-cased with whitespace removed (212 Year 2 IDs were typed in lower case). This is the within-cycle dedup key and the cross-cycle link. A serial-number-only key was tested and rejected: it added just 1–2 matches and created collisions.
- **Deduplication**: keep the latest submission per household per cycle, choosing by `SubmissionDate` desc, then `endtime` desc, then `KEY` desc (deterministic). Duplicates are flagged, never silently dropped.
- **Geography**: district comes from the preloaded `pre_district` text and is cross-checked against the household-ID prefix. The coded `district` answer is **not** used, because the Baseline and Year 1 form choice lists don't match the data (see [Data Quality](#data-quality-checks)). Region and sub-region come from a reference seed (ISO 3166-2:UG region codes), because no form collects them.
- **Bronze is immutable**: Delta `appendOnly`, and the same file always yields the same `ingest_id`. Silver reads the latest batch per cycle.
- **Status and consent**: every exported row has `status = 1` and `consent_1 = 1`. The exports contain completed, consented interviews only, so those rates are 100% by construction. Follow-up coverage is measured against the baseline cohort instead.

#### Specifications

- **Data source**: three SurveyCTO CSV exports and their three form definitions (HTML), used as the data dictionary.
- **Loading strategy**: file-based, idempotent, append-only; the latest batch wins.
- **Required Gold objects**: `fct_survey_submissions`, `dim_geography`, `dim_time`, `dim_survey_cycle`, `rpt_field_operations`, `rpt_program_summary`. Extras: `rpt_field_operations_daily`, `rpt_longitudinal_cohort`, `meta_variable_catalog`.

---

### Data Architecture

`![Data Architecture diagram](assets/images/data_architecture.png)

| Layer | Schema | What it holds | Materialisation |
|---|---|---|---|
| Landing | `rtv.landing.survey_exports` (Volume) | Untouched CSVs (audit and replay) and Parquet batches | files |
| Bronze | `rtv.bronze` | One Delta table per cycle with every source column as STRING, plus ingest metadata, column map and ingest log | append-only Delta |
| Reference | `rtv.reference` | Form-generated catalogs and reference seeds | dbt seeds |
| Silver | `rtv.silver` | Conformed core fields, valid and rejected submissions, deduplicated household × cycle | views + Delta tables |
| Gold | `rtv.gold` | Star schema, reporting tables and the variable catalog | Delta tables (liquid clustering) |

#### Technology Stack

- **Lakehouse**: Databricks (Unity Catalog, Volumes, Delta Lake, SQL Warehouse)
- **Transformation**: dbt Core 1.12 with `dbt-databricks`, plus `dbt_utils`
- **Orchestration**: Apache Airflow 3.2 (LocalExecutor, Docker Compose)
- **Ingestion**: Python 3.12, pandas/pyarrow, `databricks-sdk`, `databricks-sql-connector`
- **Dashboard**: Streamlit and Plotly, deployable as a Databricks App
- **Testing**: dbt tests and pytest

---

### Getting Started

#### Prerequisites

- A Databricks workspace with Unity Catalog and a SQL warehouse (Free Edition works)
- Docker and Docker Compose (for Airflow), **or** Python 3.11/3.12 (to run without Airflow)
- The six data files placed in `src/data/` (git-ignored; see `src/data/README.md`)

#### Setup Steps

1. **Create the catalog** in Databricks (*Catalog → Create catalog* → `rtv`). The pipeline creates the schemas (`landing`, `bronze`, `silver`, `gold`, `reference`) and the Volume itself.
2. **Configure credentials**:
   ```bash
   cp .env.example .env
   # fill DATABRICKS_HOST, DATABRICKS_HTTP_PATH (SQL warehouse -> Connection details), DATABRICKS_TOKEN
   ```
3. **Run with Airflow** (recommended):
   ```bash
   make airflow-up          # builds the image and starts Airflow at http://localhost:8080
   make airflow-trigger     # or unpause + trigger `rtv_survey_pipeline` in the UI
   ```
4. **Or run without Airflow** (same steps, same order):
   ```bash
   make install
   make pipeline            # = rtv-pipeline all
   ```
5. **Open the dashboard**: `make dashboard`. To deploy it as a Databricks App, see `dashboard/app.yaml`.
6. **Run the unit tests** (no Databricks needed): `make test`

---

### Data Loading Pipeline

#### Bronze (raw, immutable)

`bronze-prepare` reads each CSV with **every column as text**. It reads the header with the `csv` module because pandas would silently rename duplicate headers. It maps headers to Delta-safe names and stores the mapping, then adds ingest metadata and a 64-bit row hash, and writes Parquet. `bronze-publish` uploads the raw CSV and the Parquet to the Volume (never overwriting) and runs `COPY INTO` into `rtv.bronze.survey_<cycle>`. Because `COPY INTO` skips files it has already loaded, re-runs are no-ops. Finally it checks that the Delta row count equals the file row count and records the result in `_ingest_log`.

#### Silver (conformed)

- `stg_survey__<cycle>`: one macro (`stg_survey_cycle`) handles all three cycles. Per-cycle differences live in one config block: timestamp formats (Year 2 mixes two formats in one file) and whether GPS was collected. It selects the ~20 core fields out of 4,500–6,700 columns, normalises codes (`"1.0"` → `"1"`), normalises IDs, and decodes labels from the form-generated catalog.
- `slv_submissions` / `slv_submissions_rejected`: valid rows versus quarantined rows (e.g. 2 blank rows in Year 1).
- `slv_household_cycle`: within-cycle deduplication to the latest submission, with duplicate and conflicting-duplicate flags.

#### Gold (dimensional)

- `fct_survey_submissions`: **one row per household per survey cycle** after deduplication, with surrogate keys to all three dimensions.
- `dim_geography` (district × subcounty → sub-region → region, plus an Unknown member), `dim_time` (continuous calendar), `dim_survey_cycle`.
- `rpt_field_operations` (per-cycle KPIs), `rpt_field_operations_daily` (volume and status over time), `rpt_program_summary` (tidy metric table with numerator and denominator), `rpt_longitudinal_cohort` (presence patterns), and `meta_variable_catalog` (every field used, with its source column, form label and position in each cycle).

---

### Orchestration

The `rtv_survey_pipeline` DAG (`airflow/dags/rtv_survey_pipeline.py`) is linear on purpose, so each layer only builds after the one before it has passed its tests:

```
catalog → bronze_prepare → bronze_publish → dbt_deps → seed → silver → gold → quality_report
```

- Each task calls the same CLI step you can run by hand (`rtv-pipeline <step>`), so Airflow holds no business logic.
- `seed`, `silver` and `gold` each run `dbt build --select tag:<layer>`. A failing `error` test exits non-zero and stops the run. Data-test tasks don't retry, because a retry won't fix data. Ingestion tasks retry once for transient errors.
- dbt and the pipeline each run in **their own virtualenv** inside the image, so they can't break Airflow's pinned dependencies.
- `max_active_runs=1`, a timeout per task, and a failure callback (the hook point for Slack or email alerts).

<!-- After the first run, save the Airflow graph view as docs/img/airflow_dag_graph.png and embed it here. -->

---

### Dashboard

`dashboard/app.py` reads only Gold tables. Colour always means survey cycle, and every chart has a table view.

| Field operations | Program summary | Longitudinal |
|---|---|---|
| ![](docs/img/dashboard_field_operations.png) | ![](docs/img/dashboard_program_summary.png) | ![](docs/img/dashboard_longitudinal.png) |

---

### Data Quality Checks

Every layer is gated by its own `dbt build`, and `error`-severity tests stop the pipeline.

- **Seed layer**: catalog uniqueness, reference keys, and `assert_core_fields_exist_in_bronze` (**schema-drift guard**: every mapped raw column must exist in the latest Bronze batch).
- **Silver**: unique and non-null `submission_key`; non-null `household_id` and `submitted_at` (an unparseable date fails); status and district must exist in their reference tables; `assert_bronze_reconciles` (rows counted at ingest = Bronze rows = valid + rejected); `assert_district_sources_agree` (`pre_district` vs household-ID prefix); positive durations; unique `(household_id, survey_cycle)` after dedup.
- **Gold**: unique and non-null keys on every dimension; relationship tests from the fact to all three dimensions; grain uniqueness; `assert_dedup_arithmetic` (fact rows = distinct households, and removed = valid − kept); rates between 0 and 100; tidy-table grain uniqueness.
- **Monitoring (warn, never blocks)**: household-head age outside 15–110 (2 rows); form vs data district-code mismatch (all Baseline rows, 3,103 Year 1 rows); conflicting duplicates (117 households).
- **Python unit tests** (`tests/`): header sanitising (case collisions, duplicates, blanks), Bronze value fidelity and idempotency, and the form parser.

The full profiling write-up is in [docs/DATA_QUALITY.md](docs/DATA_QUALITY.md). Each run writes `reports/data_quality_report.md` and `reports/pipeline_health.json`.

---

### Repository Layout

```
├── airflow/                 Dockerfile, docker-compose.yaml, dags/rtv_survey_pipeline.py
├── dashboard/               Streamlit app + Databricks App manifest
├── dbt/                     dbt project (models/{staging,silver,gold,meta}, macros, seeds, tests)
├── docs/                    DATA_QUALITY.md, images
├── src/rtv_pipeline/        ingestion + CLI (bronze, catalog, dbt runner, report)
├── src/data/                confidential inputs (git-ignored)
├── tests/                   pytest unit tests
├── ARCHITECTURE.md  SUBMISSION.md  Makefile  pyproject.toml  .env.example
```

Additional screenshots> `/rtv-assessment/assets/images`

---

### Troubleshooting

- **`Missing environment variables`**: `.env` isn't loaded. Use `make pipeline`, or `set -a; . ./.env; set +a`.
- **`dbt deps` can't reach hub.getdbt.com** (corporate proxy): change `dbt/packages.yml` to `- git: "https://github.com/dbt-labs/dbt-utils.git"` with `revision: "1.3.0"`.
- **`assert_core_fields_exist_in_bronze` fails**: a form field was renamed in a new export. Update `dbt/seeds/core_field_map.csv` and, if needed, the cycle config in `dbt/macros/stg_survey_cycle.sql`.
- **`not_null_slv_submissions_submitted_at` fails**: a new timestamp format appeared. Add it to `ts_formats` for that cycle.
- **Re-ingesting a corrected export**: drop the new file into `src/data/` and re-run. It gets a new `ingest_id` and is appended, and Silver switches to it automatically.
