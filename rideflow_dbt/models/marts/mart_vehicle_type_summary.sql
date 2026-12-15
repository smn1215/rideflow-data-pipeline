-- Business question: average fare, distance and duration per vehicle type (and which earns most).
select
    vehicle_type,
    count(*) as completed_trips,
    coalesce(sum(fare_usd), 0) as revenue,
    avg(fare_usd) as avg_fare,
    avg(distance_km) as avg_distance_km,
    avg(duration_min) as avg_duration_min
from {{ ref('fct_trips') }}
group by vehicle_type
