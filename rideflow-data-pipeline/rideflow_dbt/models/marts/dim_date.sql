-- Calendar dimension covering every day that has trips.
with dates as (
    select distinct trip_date as date_day
    from {{ ref('int_trips_enriched') }}
)

select
    date_day,
    date_trunc('month', date_day) as month_start,
    extract(year from date_day) as year,
    extract(quarter from date_day) as quarter,
    extract(month from date_day) as month,
    extract(day from date_day) as day_of_month,
    extract(dayofweek from date_day) as day_of_week,   -- 0 = Sunday ... 6 = Saturday
    extract(dayofweek from date_day) in (0, 6) as is_weekend
from dates
