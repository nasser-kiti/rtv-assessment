/*
  Grain: one row per (district, subcounty) observed, plus one 'Unknown'
  member so every fact row joins (no NULL foreign keys).
  Hierarchy: region > sub-region > district > subcounty.
  geography_key is a hash of the natural key, so it is stable across runs
  (a row_number() key would silently re-point facts when new places appear).
*/
with observed as (
    select distinct district, subcounty
    from {{ ref('slv_household_cycle') }}
),

with_unknown as (
    select district, coalesce(subcounty, 'Unknown') as subcounty from observed
    union
    select 'Unknown', 'Unknown'
)

select
    {{ dbt_utils.generate_surrogate_key(['g.district', 'g.subcounty']) }} as geography_key,
    g.district,
    g.subcounty,
    r.hhid_prefix                                                        as district_hhid_prefix,
    coalesce(r.subregion, 'Unknown')                                     as subregion,
    coalesce(r.region_name, 'Unknown')                                   as region_name,
    coalesce(r.region_code, 'Unknown')                                   as region_code
from with_unknown as g
left join {{ ref('ref_district') }} as r on r.district = g.district
