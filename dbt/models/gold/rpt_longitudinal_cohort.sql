-- Household presence pattern across the three cycles.
-- Grain: one row per presence pattern (e.g. "B-Y1-Y2", "B-·-·").
with presence as (
    select
        household_id,
        max(case when survey_cycle_key = 'baseline' then 1 else 0 end) as in_baseline,
        max(case when survey_cycle_key = 'year1' then 1 else 0 end)    as in_year1,
        max(case when survey_cycle_key = 'year2' then 1 else 0 end)    as in_year2
    from {{ ref('fct_survey_submissions') }}
    group by household_id
)

select
    concat_ws('-',
        case when in_baseline = 1 then 'B' else '·' end,
        case when in_year1 = 1 then 'Y1' else '·' end,
        case when in_year2 = 1 then 'Y2' else '·' end)          as presence_pattern,
    in_baseline, in_year1, in_year2,
    in_baseline + in_year1 + in_year2                           as cycles_observed,
    count(*)                                                    as households,
    {{ safe_pct('count(*)', 'sum(count(*)) over ()') }}         as pct_of_all_households
from presence
group by in_baseline, in_year1, in_year2
