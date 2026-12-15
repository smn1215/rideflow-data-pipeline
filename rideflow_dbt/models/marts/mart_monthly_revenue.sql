-- Business question: monthly revenue by city and by vehicle type.
select
    date_trunc('month', date_day) as month_start,
    city_code,
    vehicle_type,
    sum(trips) as trips,
    sum(revenue) as revenue,
    sum(revenue) / nullif(sum(paid_trips), 0) as avg_fare
from {{ ref('fct_daily_revenue') }}
group by date_trunc('month', date_day), city_code, vehicle_type
