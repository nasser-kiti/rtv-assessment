/*
  Operational KPIs. Grain: one row per survey cycle.
  Formulas and denominators (also in ARCHITECTURE.md -> Metrics):
    raw_rows                     rows in the latest Bronze batch
    valid_submissions            raw_rows - rejected_rows
    deduplicated_households      distinct households after dedup (= fct rows)
    duplicate_submissions_removed valid_submissions - deduplicated_households
    dedup_impact_pct             duplicate_submissions_removed / valid_submissions
    duplicate_household_rate_pct households with >1 submission / deduplicated_households
    missing_location_rate_pct    households missing district, subcounty, parish
                                 or village / deduplicated_households
    missing_gps_rate_pct         households without GPS / deduplicated_households;
                                 NULL for cycles whose export has no GPS field
    avg / median duration        on the kept submission, minutes
*/
with raw as (
    select
        survey_cycle,
        count(*)                                     as raw_rows,
        count_if(rejection_reason is not null)       as rejected_rows
    from {{ ref('stg_survey__all') }}
    group by survey_cycle
),

valid as (
    select survey_cycle, count(*) as valid_submissions
    from {{ ref('slv_submissions') }}
    group by survey_cycle
),

kept as (
    select
        survey_cycle_key                                         as survey_cycle,
        count(*)                                                 as deduplicated_households,
        sum(is_duplicate_household)                              as households_with_duplicates,
        sum(is_conflicting_duplicate)                            as conflicting_duplicate_households,
        sum(1 - is_household_id_confirmed)                       as household_id_reentry_mismatches,
        sum(is_missing_location)                                 as households_missing_location,
        sum(is_missing_gps)                                      as households_missing_gps,
        max(case when is_missing_gps is not null then 1 else 0 end) as cycle_collects_gps,
        sum(is_completed)                                        as status_respondent_found,
        count_if(status_code = '2')                              as status_moved_away,
        count_if(status_code = '3')                              as status_not_found,
        count_if(status_code = '4')                              as status_unavailable,
        count_if(status_code = '5')                              as status_disability,
        count_if(status_code is null or status_code not in ('1','2','3','4','5')) as status_other_or_missing,
        sum(is_consented)                                        as consented_households,
        round(avg(interview_duration_min), 1)                    as avg_interview_duration_min,
        round(percentile_approx(interview_duration_min, 0.5), 1) as median_interview_duration_min
    from {{ ref('fct_survey_submissions') }}
    group by survey_cycle_key
)

select
    c.survey_cycle_key,
    c.cycle_label,
    c.cycle_order,
    c.fieldwork_start_date,
    c.fieldwork_end_date,
    c.fieldwork_days,
    r.raw_rows,
    r.rejected_rows,
    v.valid_submissions,
    k.deduplicated_households,
    v.valid_submissions - k.deduplicated_households                       as duplicate_submissions_removed,
    {{ safe_pct('v.valid_submissions - k.deduplicated_households', 'v.valid_submissions') }} as dedup_impact_pct,
    k.households_with_duplicates,
    {{ safe_pct('k.households_with_duplicates', 'k.deduplicated_households') }} as duplicate_household_rate_pct,
    k.conflicting_duplicate_households,
    k.household_id_reentry_mismatches,
    k.households_missing_location,
    {{ safe_pct('k.households_missing_location', 'k.deduplicated_households') }} as missing_location_rate_pct,
    case when k.cycle_collects_gps = 1
         then {{ safe_pct('k.households_missing_gps', 'k.deduplicated_households') }} end as missing_gps_rate_pct,
    k.status_respondent_found,
    k.status_moved_away,
    k.status_not_found,
    k.status_unavailable,
    k.status_disability,
    k.status_other_or_missing,
    {{ safe_pct('k.status_respondent_found', 'k.deduplicated_households') }} as completion_rate_pct,
    {{ safe_pct('k.consented_households', 'k.deduplicated_households') }}   as consent_rate_pct,
    k.avg_interview_duration_min,
    k.median_interview_duration_min
from {{ ref('dim_survey_cycle') }} as c
left join raw   as r on r.survey_cycle = c.survey_cycle_key
left join valid as v on v.survey_cycle = c.survey_cycle_key
left join kept  as k on k.survey_cycle = c.survey_cycle_key
