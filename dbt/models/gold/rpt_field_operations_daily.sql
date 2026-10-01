-- Submission volume over time. Grain: survey cycle x submission date x status.
-- valid_submissions counts every valid submission received that day;
-- kept_submissions counts only those that survived deduplication.
with all_subs as (
    select survey_cycle, cast(submitted_at as date) as submission_date, status_label,
           count(*) as valid_submissions
    from {{ ref('slv_submissions') }}
    group by 1, 2, 3
),

kept as (
    select survey_cycle_key as survey_cycle, cast(submitted_at as date) as submission_date,
           status_label, count(*) as kept_submissions
    from {{ ref('fct_survey_submissions') }}
    group by 1, 2, 3
)

select
    a.survey_cycle                                           as survey_cycle_key,
    cast(date_format(a.submission_date, 'yyyyMMdd') as int)  as date_key,
    a.submission_date,
    a.status_label,
    a.valid_submissions,
    coalesce(k.kept_submissions, 0)                          as kept_submissions
from all_subs as a
left join kept as k
    on k.survey_cycle = a.survey_cycle
   and k.submission_date <=> a.submission_date
   and k.status_label = a.status_label
