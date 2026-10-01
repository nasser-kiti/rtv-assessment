{{ config(tags=['gold']) }}
-- Deduplication must neither invent nor lose households:
--   fact rows per cycle  = distinct households in valid submissions
--   removed duplicates   = valid submissions - fact rows
with expected as (
    select survey_cycle, count(*) as valid_subs, count(distinct household_id) as households
    from {{ ref('slv_submissions') }} group by survey_cycle
),
fact as (
    select survey_cycle_key as survey_cycle, count(*) as fact_rows
    from {{ ref('fct_survey_submissions') }} group by survey_cycle_key
),
rpt as (
    select survey_cycle_key as survey_cycle, duplicate_submissions_removed
    from {{ ref('rpt_field_operations') }}
)
select e.*, f.fact_rows, r.duplicate_submissions_removed
from expected e
left join fact f on f.survey_cycle = e.survey_cycle
left join rpt r  on r.survey_cycle = e.survey_cycle
where f.fact_rows is null
   or f.fact_rows != e.households
   or r.duplicate_submissions_removed != e.valid_subs - e.households
