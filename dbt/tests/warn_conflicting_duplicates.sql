{{ config(severity='warn', tags=['gold']) }}
-- Monitoring: households whose duplicate submissions disagree on head-of-
-- household sex or age (>2 years) - likely an ID entered for the wrong
-- household. Surfaced for field follow-up; dedup still keeps the latest.
select survey_cycle_key, household_id, submissions_in_cycle
from {{ ref('fct_survey_submissions') }}
where is_conflicting_duplicate = 1
