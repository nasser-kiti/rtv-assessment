{{ config(tags=['seed']) }}
-- Schema-drift guard, run before any Silver model is built: every raw
-- column the field map relies on must exist in the latest Bronze batch of
-- that cycle. A renamed/removed form field fails here with a readable row
-- instead of an opaque "column not found" deep inside a Silver model.
with latest_map as (
    select m.survey_cycle, m.bronze_column
    from {{ source('bronze', '_column_map') }} as m
    join (
        select survey_cycle, max_by(ingest_id, ingested_at) as ingest_id
        from {{ source('bronze', '_ingest_log') }}
        group by survey_cycle
    ) as latest
      on latest.survey_cycle = m.survey_cycle and latest.ingest_id = m.ingest_id
)
select f.canonical_field, f.survey_cycle, f.source_column, f.bronze_column
from {{ ref('core_field_map') }} as f
left join latest_map as m
    on m.survey_cycle = f.survey_cycle and m.bronze_column = f.bronze_column
where m.bronze_column is null
