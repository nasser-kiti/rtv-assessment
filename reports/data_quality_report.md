# Data quality and pipeline health report
_Generated 2026-10-01T11:09:08+00:00 - pipeline status: **HEALTHY**_

## 1. Bronze ingest (row counts per cycle)
| survey_cycle | ingest_id | source_file | expected_row_count | loaded_row_count | source_column_count | renamed_column_count | status | ingested_at |
|---|---|---|---|---|---|---|---|---|
| baseline | afbe9685256f8770 | 01_baseline.csv | 1419 | 1419 | 6717 | 2304 | loaded | 2026-10-01 11:00:27+00:00 |
| year1 | c48f69699c2977d1 | 02_year_one.csv | 3920 | 3920 | 4518 | 2282 | loaded | 2026-10-01 11:00:29+00:00 |
| year2 | 41ebed93eb46b5df | 03_year_two.csv | 3897 | 3897 | 5606 | 1343 | loaded | 2026-10-01 11:00:31+00:00 |

## 2. Silver/Gold reconciliation and field operations
| cycle | raw_rows | rejected_rows | valid_submissions | deduplicated_households | duplicate_submissions_removed | dedup_impact_pct | duplicate_household_rate_pct | conflicting_duplicate_households | household_id_reentry_mismatches | missing_location_rate_pct | missing_gps_rate_pct | completion_rate_pct | consent_rate_pct | avg_interview_duration_min | median_interview_duration_min |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| baseline | 1419 | 0 | 1419 | 1414 | 5 | 0.35 | 0.35 | 3 | 0 | 0.00 | 0.00 | 100.00 | 100.00 | 45.8 | 42.1 |
| year1 | 3920 | 2 | 3918 | 3796 | 122 | 3.11 | 2.82 | 81 | 0 | 0.00 |  | 100.00 | 100.00 | 50.4 | 46.9 |
| year2 | 3897 | 0 | 3897 | 3852 | 45 | 1.15 | 1.14 | 33 | 0 | 0.13 |  | 100.00 | 100.00 | 56.6 | 53.8 |

## 3. Longitudinal coverage
| presence_pattern | in_baseline | in_year1 | in_year2 | cycles_observed | households | pct_of_all_households |
|---|---|---|---|---|---|---|
| ·-Y1-Y2 | 0 | 1 | 1 | 2 | 1850 | 31.63 |
| ·-·-Y2 | 0 | 0 | 1 | 1 | 1379 | 23.58 |
| ·-Y1-· | 0 | 1 | 0 | 1 | 1205 | 20.61 |
| B-·-· | 1 | 0 | 0 | 1 | 554 | 9.47 |
| B-Y1-Y2 | 1 | 1 | 1 | 3 | 504 | 8.62 |
| B-Y1-· | 1 | 1 | 0 | 2 | 237 | 4.05 |
| B-·-Y2 | 1 | 0 | 1 | 2 | 119 | 2.03 |

## 4. dbt tests by layer
- **seed**: {'success': 6, 'pass': 11}
- **silver**: {'success': 7, 'pass': 16, 'warn': 2}
  - `dbt_utils_accepted_range_slv_submissions_hhh_age__110__15` -> warn (2 rows)
  - `warn_form_district_code_mismatch` -> warn (6 rows)
- **gold**: {'success': 9, 'pass': 30, 'warn': 1}
  - `warn_conflicting_duplicates` -> warn (117 rows)
