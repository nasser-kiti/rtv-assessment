{{ config(liquid_clustered_by=['survey_cycle_key', 'date_key']) }}
/*
  Grain: one row per household per survey cycle, after within-cycle
  deduplication (the latest submission is kept - see slv_household_cycle).
  This grain answers both per-cycle operational questions (group by cycle)
  and longitudinal ones (join a household across cycles on household_id).
*/
select
    {{ dbt_utils.generate_surrogate_key(['h.household_id', 'h.survey_cycle']) }} as household_cycle_key,
    h.household_id,
    h.survey_cycle                                                   as survey_cycle_key,
    cast(date_format(h.submitted_at, 'yyyyMMdd') as int)             as date_key,
    {{ dbt_utils.generate_surrogate_key(['h.district', "coalesce(h.subcounty, 'Unknown')"]) }} as geography_key,
    h.submission_key,
    h.submitted_at,
    h.interview_started_at,
    h.interview_ended_at,
    h.form_version,

    -- status / consent
    h.status_code,
    h.status_label,
    h.consent_label,
    cast(h.is_completed as int)                                      as is_completed,
    cast(h.is_consented as int)                                      as is_consented,

    -- demographics (household head)
    h.hhh_age,
    {{ age_band('h.hhh_age') }}                                      as hhh_age_band,
    h.hhh_sex,

    -- operational measures
    round(h.duration_seconds / 60.0, 1)                              as interview_duration_min,
    h.submissions_in_cycle,
    cast(h.is_duplicate_household as int)                            as is_duplicate_household,
    cast(h.is_conflicting_duplicate as int)                          as is_conflicting_duplicate,
    cast(h.household_id_confirmed as int)                            as is_household_id_confirmed,
    case when h.district is null or h.subcounty is null
           or h.parish is null or h.village is null then 1 else 0 end as is_missing_location,
    case when h.cycle_collects_gps
         then case when h.gps_latitude is null or h.gps_longitude is null then 1 else 0 end
    end                                                              as is_missing_gps,
    h.parish,
    h.village
from {{ ref('slv_household_cycle') }} as h
