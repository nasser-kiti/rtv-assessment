-- Grain: one row per calendar day, continuous from the first to the last
-- submission date (gaps between survey cycles included so time-series
-- charts show real calendar distance).
with bounds as (
    select cast(min(submitted_at) as date) as d_min, cast(max(submitted_at) as date) as d_max
    from {{ ref('slv_submissions') }}
),

spine as (
    select explode(sequence(d_min, d_max, interval 1 day)) as calendar_date from bounds
)

select
    cast(date_format(calendar_date, 'yyyyMMdd') as int) as date_key,
    calendar_date,
    year(calendar_date)                                 as year,
    quarter(calendar_date)                              as quarter,
    month(calendar_date)                                as month,
    date_format(calendar_date, 'MMMM')                  as month_name,
    date_format(calendar_date, 'yyyy-MM')               as year_month,
    weekofyear(calendar_date)                           as iso_week,
    dayofmonth(calendar_date)                           as day_of_month,
    date_format(calendar_date, 'EEEE')                  as day_name,
    dayofweek(calendar_date) in (1, 7)                  as is_weekend
from spine
