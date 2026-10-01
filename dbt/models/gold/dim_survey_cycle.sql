-- Grain: one row per survey cycle (3 rows).
with fieldwork as (
    select
        survey_cycle,
        cast(min(submitted_at) as date) as fieldwork_start_date,
        cast(max(submitted_at) as date) as fieldwork_end_date,
        count(distinct form_version)    as form_versions_used
    from {{ ref('slv_submissions') }}
    group by survey_cycle
)

select
    c.survey_cycle                                           as survey_cycle_key,
    c.cycle_label,
    c.cycle_order,
    c.source_file,
    c.form_file,
    f.fieldwork_start_date,
    f.fieldwork_end_date,
    datediff(f.fieldwork_end_date, f.fieldwork_start_date) + 1 as fieldwork_days,
    f.form_versions_used
from {{ ref('ref_survey_cycle') }} as c
left join fieldwork as f on f.survey_cycle = c.survey_cycle
