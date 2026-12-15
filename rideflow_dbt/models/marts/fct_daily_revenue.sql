-- Grain: city x vehicle_type x day (completed trips).
select
    date_day,
    city_code,
    vehicle_type,
    count(*) as trips,
    count(fare_usd) as paid_trips,
    coalesce(sum(fare_usd), 0) as revenue,
    avg(fare_usd) as avg_fare,
    sum(case when is_surge then 1 else 0 end) as surge_trips
from {{ ref('fct_trips') }}
group by date_day, city_code, vehicle_type
