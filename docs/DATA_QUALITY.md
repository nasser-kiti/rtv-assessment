# Data quality assessment

Profiling of the three exports and the validation results from a full pipeline run. Each finding lists what was observed, why it matters, and how the pipeline handles it. Counts are for the provided files.

## Summary

| # | Finding | Impact if ignored | Handling | Guard |
|---|---|---|---|---|
| 1 | Form district code lists don't match the data in Baseline and Year 1 | 4,522 rows assigned to the wrong district (e.g. 603 Rukungiri households shown as Kyenjojo) | District from `pre_district` + household-ID prefix | `assert_district_sources_agree` (error), `warn_form_district_code_mismatch` (warn) |
| 2 | Year 2 mixes two timestamp formats in one file | 3,081 of 3,897 Year 2 submission dates (79%) would be NULL | Multiple formats per cycle, tried in order | `not_null` on `submitted_at` (error) |
| 3 | `status` and `Status` columns in every export | Delta write fails (case-insensitive names) | Deterministic rename, `Status` → `status__2`, stored in column map | unit test |
| 4 | Exact duplicate and blank headers in Baseline | pandas silently renames, hiding the source | Raw header read with `csv`; `hh_size__2`, `unnamed__2` | unit test |
| 5 | Coded values exported as floats in Year 1 (`"3.0"`) | Joins to code lists silently miss | `normalize_code()` before every join | relationship tests |
| 6 | Household IDs typed in lower case or with spaces (37 in Year 1, 212 in Year 2) | Cross-cycle links and dedup missed | `upper(remove_whitespace())` | grain tests |
| 7 | 2 fully blank rows in Year 1 | Null-key rows reach Gold | Quarantined in `slv_submissions_rejected` | `assert_bronze_reconciles` |
| 8 | Within-cycle duplicates: 156 households, 117 conflicting | Inflated counts; wrong household kept silently | Latest-submission rule, conflict flag | `assert_dedup_arithmetic` (error), `warn_conflicting_duplicates` (warn) |
| 9 | `status = 1` and `consent_1 = 1` on 100% of rows | Completion and consent "rates" look like performance but are structural | Documented; retention vs baseline used as the follow-up measure | n/a |
| 10 | Household-head age 13 and 120 (Year 2, 2 rows) | Skews demographics | Kept, flagged for field verification | `accepted_range` 15–110 (warn) |
| 11 | GPS present only in the Baseline export | A cross-cycle GPS metric would be misleading | Missing-GPS rate for Baseline only; admin-location rate for all cycles | n/a |
| 12 | Interview duration up to 760 min | Mean overstates typical interview length | Median reported alongside mean | `accepted_range` > 0 |

## Row-count reconciliation (per cycle)

| Stage | Baseline | Year 1 | Year 2 | Total |
|---|---|---|---|---|
| File rows (counted in Python at ingest) | 1,419 | 3,920 | 3,897 | 9,236 |
| Bronze Delta rows (latest batch) | 1,419 | 3,920 | 3,897 | 9,236 |
| Rejected (quarantine) | 0 | 2 | 0 | 2 |
| Valid submissions (Silver) | 1,419 | 3,918 | 3,897 | 9,234 |
| Households after dedup (Gold fact) | 1,414 | 3,796 | 3,852 | 9,062 |

Each equality in this table is an automated test.

## Validation results (full run)

| Layer | Tests | Pass | Warn | Fail |
|---|---|---|---|---|
| Seed (reference + drift guard) | 11 | 11 | 0 | 0 |
| Silver | 18 | 16 | 2 | 0 |
| Gold | 31 | 30 | 1 | 0 |
| Python unit tests | 11 | 11 | – | 0 |

The warnings are the intended monitors: the age outliers (finding 10), the form/data district mismatch (finding 1) and conflicting duplicates (finding 8).

## Recommendations for the field and data team

1. Fix the district choice lists in the archived Baseline and Year 1 form definitions, or publish the code mapping actually used, so future analysts don't trust the HTML.
2. Review the 117 conflicting duplicate households with the field supervisors. A household-ID validation constraint in SurveyCTO (a regex on the `DIS-SUB-NAM-K1234` pattern plus a preload lookup) would prevent most of them.
3. Standardise the export settings (date format, numeric format) across cycles.
4. Export non-response (status 2–5) records too, so completion can be measured against the assigned sample rather than appearing as 100%.
