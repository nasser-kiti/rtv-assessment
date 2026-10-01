/*
  Program and longitudinal metrics in one tidy (long) table.
  Grain: one row per metric_name x survey_cycle x district x month x
  household-head age band x sex x segment. Dimensions that do not apply to a
  metric are 'All'.

  numerator and denominator are stored for every row, so any roll-up (e.g.
  completion rate by district across all months) is sum(numerator) /
  sum(denominator) - never an average of rates.

  Metric definitions:
    completion_rate      households with status = respondent found
                         / deduplicated households interviewed
    consent_rate         households with consent_1 = Yes / deduplicated households
    completed_and_consented  count of households both completed and consented
                         (denominator = households) -> demographic profile
    households_by_cycles_observed  households seen in N of the 3 cycles
                         / all distinct households (longitudinal)
    baseline_retention_rate  baseline households re-interviewed in the cycle
                         / baseline households (longitudinal; by baseline district)
    consent_rate_change_pp_baseline_to_year2  year2 consent rate - baseline
                         consent rate, matched households only (percentage points)
*/
with f as (
    select f.*, g.district, date_format(f.submitted_at, 'yyyy-MM') as submission_month
    from {{ ref('fct_survey_submissions') }} as f
    join {{ ref('dim_geography') }} as g on g.geography_key = f.geography_key
),

cell as (
    select
        survey_cycle_key, district, submission_month, hhh_age_band, hhh_sex,
        count(*)                                 as households,
        sum(is_completed)                        as completed,
        sum(is_consented)                        as consented,
        sum(is_completed * is_consented)         as completed_and_consented
    from f
    group by 1, 2, 3, 4, 5
),

program as (
    select 'completion_rate' as metric_name, survey_cycle_key, district, submission_month,
           hhh_age_band, hhh_sex, 'All' as segment, completed as numerator, households as denominator
    from cell
    union all
    select 'consent_rate', survey_cycle_key, district, submission_month,
           hhh_age_band, hhh_sex, 'All', consented, households
    from cell
    union all
    select 'completed_and_consented', survey_cycle_key, district, submission_month,
           hhh_age_band, hhh_sex, 'All', completed_and_consented, households
    from cell
),

presence as (
    select household_id, count(distinct survey_cycle_key) as cycles_observed
    from f group by household_id
),

by_cycles_observed as (
    select 'households_by_cycles_observed' as metric_name, 'all' as survey_cycle_key,
           'All' as district, 'All' as submission_month, 'All' as hhh_age_band, 'All' as hhh_sex,
           concat('observed_in_', cycles_observed, '_cycle', case when cycles_observed > 1 then 's' else '' end) as segment,
           count(*) as numerator,
           sum(count(*)) over () as denominator
    from presence
    group by cycles_observed
),

baseline as (
    select household_id, district, is_consented from f where survey_cycle_key = 'baseline'
),

retention as (
    select 'baseline_retention_rate' as metric_name, cyc.survey_cycle_key,
           b.district, 'All' as submission_month, 'All' as hhh_age_band, 'All' as hhh_sex,
           'baseline_cohort' as segment,
           count(fu.household_id) as numerator,
           count(*)               as denominator
    from baseline as b
    cross join (select 'year1' as survey_cycle_key union all select 'year2') as cyc
    left join f as fu
        on fu.household_id = b.household_id and fu.survey_cycle_key = cyc.survey_cycle_key
    group by cyc.survey_cycle_key, b.district
),

matched_consent as (
    select 'consent_rate_change_pp_baseline_to_year2' as metric_name, 'year2' as survey_cycle_key,
           'All' as district, 'All' as submission_month, 'All' as hhh_age_band, 'All' as hhh_sex,
           'matched_baseline_year2' as segment,
           sum(y2.is_consented) - sum(b.is_consented) as numerator,
           count(*)                                   as denominator
    from baseline as b
    join f as y2 on y2.household_id = b.household_id and y2.survey_cycle_key = 'year2'
)

select
    metric_name, survey_cycle_key, district, submission_month, hhh_age_band, hhh_sex, segment,
    numerator, denominator,
    {{ safe_pct('numerator', 'denominator') }} as metric_value
from (
    select * from program
    union all select * from by_cycles_observed
    union all select * from retention
    union all select * from matched_consent
) as metrics
