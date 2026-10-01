{# Coded answers arrive as "1" in some exports and "1.0" in others (year1
   was round-tripped through a float column). Normalise before any join. #}
{% macro normalize_code(col) -%}
    nullif(regexp_replace(trim(cast({{ col }} as string)), '\\.0+$', ''), '')
{%- endmacro %}

{# Household ID as typed by enumerators: case and stray whitespace vary
   (212 year2 rows are lower-case, one ID has an inner space). Upper-case and
   strip all whitespace; punctuation is kept because it is part of the ID. #}
{% macro normalize_household_id(col) -%}
    nullif(upper(regexp_replace({{ col }}, '\\s+', '')), '')
{%- endmacro %}

{# pre_subcounty is preloaded free text: baseline uses "KAN-KAYONZA",
   later cycles "Kayonza". Drop the district prefix and title-case. #}
{% macro clean_subcounty(col) -%}
    nullif(initcap(trim(regexp_replace({{ col }}, '^[A-Za-z]{2,5}-', ''))), '')
{%- endmacro %}

{% macro clean_text(col) -%}
    nullif(initcap(trim({{ col }})), '')
{%- endmacro %}

{# Household-head age bands used across every demographic view. #}
{% macro age_band(col) -%}
    case
        when {{ col }} is null then 'Unknown'
        when {{ col }} < 18 then 'Under 18'
        when {{ col }} < 25 then '18-24'
        when {{ col }} < 35 then '25-34'
        when {{ col }} < 45 then '35-44'
        when {{ col }} < 55 then '45-54'
        when {{ col }} < 65 then '55-64'
        else '65+'
    end
{%- endmacro %}

{% macro safe_pct(numerator, denominator) -%}
    round(100.0 * ({{ numerator }}) / nullif(({{ denominator }}), 0), 2)
{%- endmacro %}

{# Try each known export format in order; NULL only if none match. #}
{% macro parse_timestamp(col, formats) -%}
    coalesce(
        {%- for fmt in formats %}
        try_to_timestamp({{ col }}, '{{ fmt }}'),
        {%- endfor %}
        cast(null as timestamp)
    )
{%- endmacro %}
