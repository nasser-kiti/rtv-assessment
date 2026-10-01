# Architecture and design rationale

This document covers the decisions the brief asks for: three-cycle ingest, grains, deduplication, cross-cycle alignment, the ELT choice, metrics, performance, and how the design maps to RTV's Databricks platform. Every number below comes from a full run against the provided exports.

## 1. Technology choices

| Need | Choice | Why |
|---|---|---|
| Warehouse for wide, multi-file survey data | **Databricks SQL on Delta (Unity Catalog)** | This is RTV's production platform. Delta handles thousands of columns, `COPY INTO` gives idempotent file loads, UC gives one governed namespace (catalog to schema per layer) with lineage and column-level access control for PII. |
| Data lake foundation | **UC Volume** `rtv.landing.survey_exports` | Governed object storage inside UC. It keeps the untouched CSV (audit/replay) next to the Parquet batch that was loaded. |
| Transformation | **dbt Core + dbt-databricks** | SQL transformations that are version-controlled, tested and documented; the same code runs in dev and prod. |
| Orchestration | **Airflow 3 (Docker Compose, LocalExecutor)** | Already in the stack. LocalExecutor is enough for a 9-task linear DAG, and compute happens in Databricks, so no Celery/Redis is needed. |
| Dashboard | **Streamlit on Databricks SQL** | Runs locally, or unchanged as a Databricks App (`app.yaml`) next to the data. |

## 2. ELT, not ETL

Data is **loaded first and transformed inside the warehouse**:

- Bronze keeps every source column as text, so nothing is lost or reinterpreted before it's governed. Any new question about the 6,700 columns can be answered later from Bronze without re-ingesting.
- Business logic (decoding, deduplication, metrics) lives in dbt SQL. It's versioned, reviewed and tested, and changing a rule is a re-run, not a re-ingest.
- The only pre-load processing is technical, not business logic: mapping headers to Delta-safe names, computing a row hash and the file hash, and writing Parquet. That has to happen at the edge, because the raw headers can't be Delta columns as-is (§3).

## 3. Three-cycle ingest (Bronze)

| | Baseline | Year 1 | Year 2 |
|---|---|---|---|
| Rows | 1,419 | 3,920 | 3,897 |
| Source columns | 6,717 | 4,518 | 5,606 |
| Headers renamed for Delta | 2,304 | 2,282 | 1,343 |

**Header problems found by profiling, and how they're handled:**

- `status` (form field) and `Status` (analyst column) both exist in every file. Delta column names are case-insensitive, so the write would fail. The first occurrence keeps the name and later ones get `__2`.
- Baseline has **exact duplicate headers** (`hh_size` ×2, income columns ×2) and 3 blank headers. pandas would silently rename these, so the header is read with the `csv` module.
- About 120–200 headers per file contain spaces, `%`, `+`, `()` or `/`. They become snake_case.

Every rename is stored in `bronze._column_map` (source position, original header, Bronze name), so **all source columns are preserved** and traceable.

**Repeatable and immutable:**

- `ingest_id` is the first 16 hex characters of the file's SHA-256. The same file maps to the same Volume path, which `COPY INTO` has already loaded, so a re-run is a no-op.
- A corrected export gets a new `ingest_id` and is appended as a new batch.
- Tables are set to `delta.appendOnly = true`, so Bronze history can't be updated or deleted.
- After loading, the Delta row count must equal the file's row count. The result is recorded in `bronze._ingest_log` and the task fails on a mismatch.
- Ingest metadata on every row: `ingest_id`, `ingested_at`, `source_file`, `source_file_sha256`, `source_row_number`, `survey_cycle`, `row_hash`.
- `row_hash` is a 64-bit vectorised content fingerprint for change detection. A row-wise SHA-256 over 6,700 columns is impractically slow in Python, and collision odds for about 10k rows are around 1e-12.

## 4. Schema management across cycles

- Field names are identical across the three forms for every core field used downstream. That was verified, and it's enforced by `assert_core_fields_exist_in_bronze`, which runs **before** any Silver model.
- Everything that does differ per cycle sits in one config block in `macros/stg_survey_cycle.sql`:
  - **Timestamp formats.** Baseline uses `6/30/2020, 6:49:56 PM`, Year 1 uses `Aug 18, 2022 10:47:35 PM`, and **Year 2 mixes `2023-08-06 11:06:47` (816 rows) and `2023-08-05 22:15:40.000` (3,081 rows)** in the same file. Formats are tried in order, and a value that matches none fails the `not_null` test instead of disappearing.
  - **GPS** exists only in the Baseline export.
- Codes exported as floats in Year 1 (`"3.0"`) are normalised before every join.
- `seeds/core_field_map.csv` documents, per cycle, which raw column feeds each conformed field and how it's transformed. Joined with the form text and the column map, it becomes `gold.meta_variable_catalog`, the **variable catalog** for every field used in Silver and Gold.
- Adding a fourth cycle means adding one config entry, a three-line staging model and field-map rows.

## 5. Household grain and cross-cycle linkage

**Identifier:** `household_id = upper(remove_whitespace(hhid_2))`.

- `hhid_2` comes from the tracking sheet (format `DIS-SUB-NAM-K1234`), and enumerators type it twice. After normalisation, `hhid_2` and `hhid_2_again` match on every row.
- Raw case and whitespace vary: 37 Year 1 and 212 Year 2 IDs are lower case, and one ID has an inner space.
- Alternative tested: linking on district prefix plus serial number only. It gained only 1–2 extra matches per cycle pair and caused 10 collisions where different IDs share a serial, so it was rejected.

**Linkage result** (5,848 distinct households):

| Pattern | Households | | Pattern | Households |
|---|---|---|---|---|
| Y1-Y2 only | 1,850 | | B only | 554 |
| Y2 only | 1,379 | | B-Y1-Y2 | 504 |
| Y1 only | 1,205 | | B-Y1 / B-Y2 | 237 / 119 |

The cohort is **not closed**. Rubanda first appears in Year 1, and most Year 1 and Year 2 households were never in the Baseline export. "Observed in one cycle" therefore mixes attrition with later enrolment, so the like-for-like longitudinal measure is **baseline retention**: 52.4% re-interviewed in Year 1 and 44.1% in Year 2.

## 6. Within-cycle deduplication

Rule: keep the **latest submission per household per cycle**. Tie-breakers, in order:

1. `submitted_at` desc: the latest server receipt is treated as the final or corrected interview.
2. `interview_ended_at` desc: if submissions arrived in the same minute, keep the interview that finished last on the device.
3. `submission_key` desc: a deterministic last resort, so re-runs always keep the same row.

Nulls sort last at every step.

| | Baseline | Year 1 | Year 2 |
|---|---|---|---|
| Valid submissions | 1,419 | 3,918 | 3,897 |
| Households after dedup | 1,414 | 3,796 | 3,852 |
| Duplicates removed (dedup impact) | 5 (0.35%) | 122 (3.11%) | 45 (1.15%) |
| Households with >1 submission | 5 | 107 | 44 |
| …of which **conflicting** | 3 | 81 | 33 |

**Finding:** 117 of 156 duplicate households (75%) have copies that disagree on household-head sex or age by more than 2 years. Those are most likely different households entered under one ID, not resubmissions. The brief's rule is still applied, but the cases are flagged (`is_conflicting_duplicate`, the warn test, and the dashboard KPI) for field follow-up rather than hidden.

## 7. Geography (multi-level, from coded values)

- **The form choice lists are wrong for two cycles.** In Baseline, codes 1/2/4 are labelled Kyenjojo/Kagadi/(missing) on the form, but the rows are Rukungiri, Kanungu and Mitooma households. In Year 1, codes 3/5/7 are labelled Kisoro/Rukungiri/(missing), but the rows are Rukungiri, Mitooma and Rubanda.
- This was established by three independent sources that agree on 100% of rows: the preloaded `pre_district`, the household-ID prefix (`RUK-`, `KAN-`, `MIT-`, `RUB-`), and the subcounties.
- **Decision:** district = `pre_district`, falling back to the ID prefix. The disagreement is an `error` test. The form decode is kept as a **warn** monitor, which would otherwise have mislabelled 4,522 rows.
- Subcounty: `pre_subcounty` with the Baseline `KAN-` style prefix stripped and title-cased.
- Region and sub-region aren't collected by any form, so they come from `seeds/ref_district.csv`. All four cohort districts are in the Western region (`UG-W`, ISO 3166-2:UG); the sub-regions are Kigezi and Ankole.
- `dim_geography` grain: district × subcounty, with a hashed (stable) key and an Unknown member, so the fact never has a NULL foreign key.

## 8. Gold model

| Object | Grain | Notes |
|---|---|---|
| `fct_survey_submissions` | household × survey cycle (after dedup) | Keys to cycle, date and geography; status, consent, demographics, duration, dedup and location flags |
| `dim_geography` | district × subcounty | region > sub-region > district > subcounty |
| `dim_time` | calendar day (1,156 days, continuous) | `date_key` = yyyymmdd |
| `dim_survey_cycle` | cycle | Fieldwork window, form versions used |
| `rpt_field_operations` | cycle | Operational KPIs (§9) |
| `rpt_field_operations_daily` | cycle × date × status | Volume over time, valid vs kept |
| `rpt_program_summary` | metric × cycle × district × month × age band × sex × segment | Tidy table with numerator, denominator and value |
| `rpt_longitudinal_cohort` | presence pattern | Households seen in each combination of cycles |
| `meta_variable_catalog` | field × cycle | Source column, form label, position, transformation |

`rpt_program_summary` is long-format on purpose: storing numerator and denominator lets any roll-up compute `sum(num) / sum(den)`, never an average of rates.

## 9. Metrics: formulas and denominators

| Metric | Formula | Denominator / caveat |
|---|---|---|
| Raw submissions | rows in the latest Bronze batch | per cycle |
| Deduplicated submissions | fact rows | = distinct households |
| Duplicate household rate | households with >1 submission ÷ deduplicated households | within cycle |
| Dedup impact | (valid − deduplicated) ÷ valid | within cycle |
| Missing location rate | households missing district, subcounty, parish **or** village ÷ deduplicated households | Admin location, comparable across cycles |
| Missing GPS rate | households with no GPS ÷ deduplicated households | **Baseline only**: Year 1 and Year 2 exports contain no GPS columns, so it can't be defined consistently and is NULL for them |
| Submissions by status | count by conformed status | Codes 1–5 mean the same in all forms (wording differs slightly; conformed in `ref_status`) |
| Avg / median duration | SurveyCTO `duration` of the kept submission, in minutes | Median preferred: forms left open push the max to about 12.7 h |
| Completion rate | status = respondent found ÷ deduplicated households | **100% by construction**: the exports contain found respondents only, so non-response isn't observable |
| Consent rate | `consent_1` = Yes ÷ deduplicated households | **100% by construction** (same reason) |
| Baseline retention *(longitudinal)* | baseline households seen again in cycle N ÷ baseline households | By baseline district: Kanungu 29%, Mitooma 56%, Rukungiri 64% in Year 1 |
| Households by cycles observed *(longitudinal)* | households in 1/2/3 cycles ÷ distinct households | 53.7% / 37.7% / 8.6%; open cohort, see §5 |
| Consent change, Baseline to Year 2 *(longitudinal)* | Year 2 rate − Baseline rate, matched households | 0 pp, structurally (see above) |

Demographic age bands (household head): Under 18, 18–24, 25–34, 35–44, 45–54, 55–64, 65+, Unknown.

## 10. Performance and scalability

- **Column pruning:** staging selects about 20 of 4,500–6,700 columns. Delta/Parquet is columnar, so only those columns are read; Bronze width costs storage, not query time.
- **Statistics on wide tables:** Delta collects stats on the first 32 columns by default, but the ingest metadata sits at the end of 6,700. `delta.dataSkippingStatsColumns` targets `ingest_id`, `ingested_at`, `survey_cycle` and `source_row_number`, so the "latest batch" filter prunes files.
- **Liquid clustering** (not Hive partitioning) on `slv_submissions (survey_cycle)`, `slv_household_cycle (survey_cycle, household_id)` and `fct_survey_submissions (survey_cycle_key, date_key)`. At about 10k rows partitioning would only create small files; liquid clustering adapts as data grows, without a rewrite.
- **Incremental ingest:** `COPY INTO` only loads new files. For continuous SurveyCTO pulls, switch to Auto Loader (`cloudFiles`) on the same Volume path.
- **Scale-out path:** at millions of submissions, make `slv_submissions` an incremental dbt model (merge on `submission_key`, filtered by `ingest_id`). Gold aggregates are already small.
- Full run time is dominated by warehouse start-up. Locally, Bronze preparation for all three files takes about 17 s.

## 11. Mapping to RTV's production platform

- **Unity Catalog:** separate catalogs per environment (`rtv_dev`, `rtv_prod`; only `UC_CATALOG` changes). Grants per schema: analysts read `gold`, engineers own `bronze`/`silver`.
- **PII:** the Bronze and Silver tables hold names, phone numbers and GPS. Apply UC column masks or row filters and tag PII columns. Gold exposes no direct identifiers apart from `household_id`, which could be hashed for wider audiences.
- **Jobs:** the same steps can run as a Databricks Workflow (a Python wheel task for ingestion and the native dbt task) if RTV prefers it to Airflow; the CLI is the shared contract.
- **CI/CD:** run `dbt build` against a dev catalog on every PR, and deploy with Databricks Asset Bundles.
