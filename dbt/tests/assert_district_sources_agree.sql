{{ config(tags=['silver']) }}
-- District comes from the preloaded tracking-sheet text (pre_district).
-- The household ID carries the district too (KAN-, RUK-, MIT-, RUB-).
-- If the two ever disagree the geography is not trustworthy -> fail.
select s.survey_cycle, s.district, s.household_id_prefix, count(*) as n
from {{ ref('slv_submissions') }} as s
left join {{ ref('ref_district') }} as r on r.district = s.district
where r.hhid_prefix is null or r.hhid_prefix != s.household_id_prefix
group by 1, 2, 3
