-- Business question: completed-trip rate and cancellation / no-show rate per city.
-- Uses every trip status, so it reads from the intermediate model rather than fct_trips.
select
    date_trunc('month', trip_date) as month_start,
    city_code,
    count(*) as requested_trips,
    sum(case when status = 'completed' then 1 else 0 end) as completed_trips,
    sum(case when status in ('cancelled_rider', 'cancelled_driver') then 1 else 0 end) as cancelled_trips,
    sum(case when status = 'no_show' then 1 else 0 end) as no_show_trips,
    round(sum(case when status = 'completed' then 1 else 0 end) * 1.0 / count(*), 4) as completion_rate,
    round(sum(case when status in ('cancelled_rider', 'cancelled_driver') then 1 else 0 end) * 1.0 / count(*), 4) as cancellation_rate,
    round(sum(case when status = 'no_show' then 1 else 0 end) * 1.0 / count(*), 4) as no_show_rate
from {{ ref('int_trips_enriched') }}
group by date_trunc('month', trip_date), city_code
