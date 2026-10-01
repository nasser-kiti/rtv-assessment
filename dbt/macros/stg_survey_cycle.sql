{#
  One macro builds the staging model for every cycle, so the conformed
  schema is defined once. Everything that differs between cycles is in the
  `cycles` config below - this is where schema evolution is handled:

    * timestamp formats - each export renders dates differently, and year2
      mixes two formats inside the same file (profiled):
        baseline "6/30/2020, 6:49:56 PM"
        year1    "Aug 18, 2022 10:47:35 PM"
        year2    "2023-08-06 11:06:47" (816 rows) and
                 "2023-08-05 22:15:40.000" (3,081 rows)
      Formats are tried in order; a value matching none stays NULL and fails
      the not_null test on submitted_at.
    * has_gps           - GPS columns exist only in the baseline export.

  Field names themselves are identical across the three forms for every
  core field (verified, and enforced by tests/assert_core_fields_exist_in_bronze.sql).
  A new cycle = one new entry here + one 3-line staging model.
#}
{% macro stg_survey_cycle(cycle) %}
{%- set cycles = {
    "baseline": {"ts_formats": ["M/d/yyyy, h:mm:ss a"],   "has_gps": true},
    "year1":    {"ts_formats": ["MMM d, yyyy h:mm:ss a"], "has_gps": false},
    "year2":    {"ts_formats": ["yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd HH:mm:ss"], "has_gps": false},
} -%}
{%- set cfg = cycles[cycle] -%}

{%- set src = source('bronze', 'survey_' ~ cycle) -%}

with latest_batch as (
    -- Bronze is append-only; Silver reads only the newest ingest batch.
    select * from {{ src }}
    where ingest_id = (select max_by(ingest_id, ingested_at) from {{ src }})
),

typed as (
    select
        key                                                         as submission_key,
        '{{ cycle }}'                                               as survey_cycle,
        hhid_2                                                      as household_id_raw,
        {{ normalize_household_id('hhid_2') }}                      as household_id,
        {{ normalize_household_id('hhid_2') }}
            <=> {{ normalize_household_id('hhid_2_again') }}         as household_id_confirmed,
        {{ parse_timestamp('submissiondate', cfg.ts_formats) }}     as submitted_at,
        {{ parse_timestamp('starttime', cfg.ts_formats) }}          as interview_started_at,
        {{ parse_timestamp('endtime', cfg.ts_formats) }}            as interview_ended_at,
        try_cast(duration as double)                                as duration_seconds,
        {{ normalize_code('formdef_version') }}                     as form_version,
        {{ normalize_code('status') }}                              as status_code,
        {{ normalize_code('consent_1') }}                           as consent_code,
        {{ normalize_code('district') }}                            as district_code,
        {{ clean_text('pre_district') }}                            as district_preload,
        {{ clean_subcounty('pre_subcounty') }}                      as subcounty,
        {{ clean_text('pre_parish') }}                              as parish,
        {{ clean_text('pre_village') }}                             as village,
        {%- if cfg.has_gps %}
        try_cast(gps_latitude as double)                            as gps_latitude,
        try_cast(gps_longitude as double)                           as gps_longitude,
        {%- else %}
        cast(null as double)                                        as gps_latitude,
        cast(null as double)                                        as gps_longitude,
        {%- endif %}
        {{ cfg.has_gps | string | lower }}                          as cycle_collects_gps,
        cast(try_cast(hhh_age as double) as int)                    as hhh_age,
        {{ normalize_code('hhh_sex') }}                             as hhh_sex_code,
        row_hash,
        ingest_id,
        ingested_at,
        source_file,
        source_row_number
    from latest_batch
)

select
    t.*,
    -- District: preloaded tracking-sheet text, falling back to the
    -- household-ID prefix. The coded `district` answer is NOT used for the
    -- label because the baseline/year1 form choice lists disagree with the
    -- data (see warn_form_district_code_mismatch test).
    coalesce(t.district_preload, prefix.district)                  as district,
    split(t.household_id, '-')[0]                                  as household_id_prefix,
    form_district.label                                            as district_form_label,
    coalesce(st.status_label, 'Unknown status code: ' || t.status_code) as status_label,
    coalesce(st.is_completed, false)                               as is_completed,
    coalesce(cons.label, 'Unknown')                                as consent_label,
    t.consent_code = '1'                                           as is_consented,
    coalesce(sex.label, 'Unknown')                                 as hhh_sex,
    case
        when t.submission_key is null then 'missing_submission_key'
        when t.household_id is null   then 'missing_household_id'
    end                                                            as rejection_reason
from typed as t
left join {{ ref('ref_district') }} as prefix
    on prefix.hhid_prefix = split(t.household_id, '-')[0]
left join {{ ref('choice_catalog') }} as form_district
    on form_district.survey_cycle = '{{ cycle }}'
   and form_district.field_name = 'district'
   and form_district.code = t.district_code
left join {{ ref('ref_status') }} as st
    on st.status_code = t.status_code
left join {{ ref('choice_catalog') }} as cons
    on cons.survey_cycle = '{{ cycle }}'
   and cons.field_name = 'consent_1'
   and cons.code = t.consent_code
left join {{ ref('choice_catalog') }} as sex
    on sex.survey_cycle = '{{ cycle }}'
   and sex.field_name = 'hhh_sex'
   and sex.code = t.hhh_sex_code
{% endmacro %}
