{{ config(liquid_clustered_by=['survey_cycle', 'household_id']) }}
/*
  Within-cycle deduplication to the latest submission per household.
  Grain: one row per (household_id, survey_cycle).

  Tie-breakers, in order (documented in ARCHITECTURE.md):
    1. submitted_at desc     - latest server receipt is treated as the
                               enumerator's final/corrected interview
    2. interview_ended_at desc - same receipt minute: the interview that
                               finished last on the device
    3. submission_key desc   - deterministic last resort (SurveyCTO uuid),
                               so re-runs always keep the same row
  Nulls sort last at every step, so a parsable record always wins.

  Duplicates are flagged rather than silently collapsed. A duplicate is
  "conflicting" when the copies disagree on household-head sex or on age by
  more than 2 years - a sign of an ID typed for the wrong household rather
  than a resubmission.
*/
with ranked as (
    select
        s.*,
        row_number() over (
            partition by survey_cycle, household_id
            order by submitted_at desc nulls last,
                     interview_ended_at desc nulls last,
                     submission_key desc
        ) as submission_rank,
        count(*) over (partition by survey_cycle, household_id)                   as submissions_in_cycle,
        max(hhh_age) over (partition by survey_cycle, household_id)
          - min(hhh_age) over (partition by survey_cycle, household_id)           as hhh_age_spread,
        size(collect_set(hhh_sex_code) over (partition by survey_cycle, household_id)) as hhh_sex_variants
    from {{ ref('slv_submissions') }} as s
)

select
    {{ dbt_utils.star(from=ref('slv_submissions'), relation_alias='ranked') }},
    submissions_in_cycle,
    submissions_in_cycle > 1                                         as is_duplicate_household,
    submissions_in_cycle > 1
      and (coalesce(hhh_age_spread, 0) > 2 or hhh_sex_variants > 1)  as is_conflicting_duplicate
from ranked
where submission_rank = 1
