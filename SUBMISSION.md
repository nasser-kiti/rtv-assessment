# Submission note

| | |
|---|---|
| Candidate | Nasser Kiti |
| Commit SHA to evaluate | `https://github.com/nasser-kiti/rtv-assessment/commit/7c6b730e0a03f2ae8e871fb514e46b852d83dbaf` |
| Hours spent | `5:00` |
| Stack | Databricks (Unity Catalog, Volumes, Delta) · dbt Core + dbt-databricks · Airflow 3 · Streamlit |
| AI assistance | `I used to analyse the the forms to help me understand the HTML forms, troubleshoot failed package resolutions for the dbt-databricks connection and dag failures, evaluatie and write tests, map out repository structure and translate findings into respetive documentation` |

## How to evaluate

1. Put the six data files in `src/data/` and copy `.env.example` to `.env` with a Databricks SQL warehouse host, HTTP path and token.
2. `make airflow-up`, then trigger `rtv_survey_pipeline` (or `make install && make pipeline` without Docker).
3. Check `reports/data_quality_report.md` and the Gold tables in `rtv.gold`; run `make dashboard`.
4. `make test` runs the unit tests without Databricks.

## Assumptions

1. **Household identifier** = `hhid_2`, upper-cased with whitespace removed. It's the tracking-sheet ID, entered twice by the enumerator, and both entries agree on every row after normalisation.
2. **"Latest submission"** = latest `SubmissionDate` (server receipt), then `endtime`, then `KEY`. Conflicting duplicates are still resolved by this rule but flagged.
3. **District** is taken from the preloaded `pre_district`, not the coded `district` answer, because the provided form HTML labels those codes differently from the data (see `docs/DATA_QUALITY.md` #1). Three independent sources agree on 100% of rows.
4. **Region and sub-region** aren't in any form. They come from Uganda's administrative geography (ISO 3166-2:UG); all cohort districts are in the Western region.
5. **Submission date** for `dim_time` = `SubmissionDate`, the server timestamp. It's treated as a naive local timestamp because the export carries no timezone.
6. **Completion and consent** are 100% because the exports contain only found, consented interviews. These metrics are reported with that caveat, and follow-up coverage is measured as baseline retention.
7. **Missing location** = any of district, subcounty, parish or village blank. GPS-based missingness is reported for Baseline only, because later exports have no GPS columns.
8. **Confidentiality:** the data files, `.env`, build output and dbt artefacts are git-ignored. Only aggregate counts appear in the docs and screenshots.

## Production next steps

1. **Environments and CI/CD:** `rtv_dev`/`rtv_prod` catalogs; `dbt build` against dev on every PR; deploy with Databricks Asset Bundles.
2. **PII governance:** Unity Catalog tags plus column masks on names, phone numbers and GPS in Bronze/Silver; hash `household_id` for wider Gold audiences.
3. **Ingestion:** pull directly from the SurveyCTO API on a schedule into the Volume, and replace `COPY INTO` with Auto Loader for continuous arrival.
4. **Incremental Silver:** make `slv_submissions` incremental (merge on `submission_key`) once volumes grow.
5. **Alerting:** route the DAG's failure callback and dbt warn results to Slack/email; add dbt source freshness once exports arrive on a schedule.
6. **Field feedback loop:** send the conflicting-duplicate list to field supervisors after each run, and add household-ID validation in the SurveyCTO form.
7. **Wider variable coverage:** extend `core_field_map` beyond the operational core (income, PPI, WASH indicators) using the generated `variable_catalog`.
