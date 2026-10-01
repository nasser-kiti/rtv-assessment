-- Every Bronze row from the latest batch of each cycle, conformed.
-- Grain: one row per raw export row (including rows later rejected).
{% for cycle in ['baseline', 'year1', 'year2'] %}
select * from {{ ref('stg_survey__' ~ cycle) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
