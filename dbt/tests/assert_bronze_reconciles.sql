{{ config(tags=['silver']) }}
-- Row-count reconciliation across the layer boundary, per cycle:
--   rows counted in Python at ingest (_ingest_log.expected_row_count)
--   = rows in the Delta Bronze batch read by Silver
--   = valid + rejected rows in Silver.
-- Any returned row is a failure.
with log as (
    select survey_cycle, max_by(expected_row_count, ingested_at) as expected_rows
    from {{ source('bronze', '_ingest_log') }}
    group by survey_cycle
),
stg as (
    select survey_cycle, count(*) as bronze_rows from {{ ref('stg_survey__all') }} group by survey_cycle
),
valid as (
    select survey_cycle, count(*) as n from {{ ref('slv_submissions') }} group by survey_cycle
),
rejected as (
    select survey_cycle, count(*) as n from {{ ref('slv_submissions_rejected') }} group by survey_cycle
)
select log.survey_cycle, log.expected_rows, stg.bronze_rows,
       coalesce(valid.n, 0) as valid_rows, coalesce(rejected.n, 0) as rejected_rows
from log
left join stg      on stg.survey_cycle = log.survey_cycle
left join valid    on valid.survey_cycle = log.survey_cycle
left join rejected on rejected.survey_cycle = log.survey_cycle
where stg.bronze_rows is null
   or log.expected_rows != stg.bronze_rows
   or stg.bronze_rows != coalesce(valid.n, 0) + coalesce(rejected.n, 0)
