{{ config(liquid_clustered_by=['survey_cycle']) }}
-- Valid submissions, all of them (before deduplication).
-- Grain: one row per SurveyCTO submission (submission_key).
select {{ dbt_utils.star(from=ref('stg_survey__all'), except=['rejection_reason']) }}
from {{ ref('stg_survey__all') }}
where rejection_reason is null
