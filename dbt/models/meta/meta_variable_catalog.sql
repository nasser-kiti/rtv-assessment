/*
  Variable catalog for every field used in Silver and Gold.
  Grain: one row per conformed field per survey cycle.
  Joins three sources of truth:
    core_field_map   - which raw column feeds the field, and how it is transformed
    variable_catalog - the form's own question text / hint (from the HTML tool)
    bronze._column_map - where the column physically sits in the raw export
  SurveyCTO system fields (KEY, SubmissionDate, duration...) are not form
  questions, so their form_label is NULL by design.
*/
with latest_map as (
    select m.*
    from {{ source('bronze', '_column_map') }} as m
    join (
        select survey_cycle, max_by(ingest_id, ingested_at) as ingest_id
        from {{ source('bronze', '_ingest_log') }}
        group by survey_cycle
    ) as latest
      on latest.survey_cycle = m.survey_cycle and latest.ingest_id = m.ingest_id
)

select
    f.canonical_field,
    f.survey_cycle,
    f.source_column,
    f.bronze_column,
    m.source_position,
    m.source_column is not null as present_in_export,
    f.used_in,
    f.transformation,
    v.field_label as form_label,
    v.hint as form_hint,
    v.is_coded,
    v.n_choices
from {{ ref('core_field_map') }} as f
left join latest_map as m
    on m.survey_cycle = f.survey_cycle and m.bronze_column = f.bronze_column
left join {{ ref('variable_catalog') }} as v
    on v.survey_cycle = f.survey_cycle and v.field_name = f.source_column
