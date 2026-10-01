{{ config(severity='warn', tags=['silver']) }}
-- Monitoring, not a gate. The baseline and year1 form HTML label district
-- codes differently from what the data contains (e.g. baseline code 1 =
-- "Kyenjojo" on the form, but every such row is a Rukungiri household).
-- This returns how many rows would be mislabelled if the form were trusted.
select survey_cycle, district_code, district_form_label, district as district_used, count(*) as n
from {{ ref('slv_submissions') }}
where district_form_label is null or district_form_label != district
group by 1, 2, 3, 4
