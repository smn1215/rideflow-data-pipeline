-- One query per business question, run against the Gold layer.
-- Compile with `dbt compile --select business_questions` or paste the SQL into a worksheet
-- (use the GOLD schema).

-- 1a. Daily revenue by city and vehicle type
select date_day, city_code, vehicle_type, trips, revenue, avg_fare
from {{ ref('fct_daily_revenue') }}
order by date_day, city_code, vehicle_type;

-- 1b. Monthly revenue by city
select month_start, city_code, sum(revenue) as revenue
from {{ ref('mart_monthly_revenue') }}
group by month_start, city_code
order by month_start, revenue desc;

-- 1c. Monthly revenue by vehicle type
select month_start, vehicle_type, sum(revenue) as revenue
from {{ ref('mart_monthly_revenue') }}
group by month_start, vehicle_type
order by month_start, revenue desc;

-- 2. Completed-trip, cancellation and no-show rates per city
select
    city_code,
    sum(requested_trips) as requested_trips,
    round(sum(completed_trips) * 1.0 / sum(requested_trips), 3) as completion_rate,
    round(sum(cancelled_trips) * 1.0 / sum(requested_trips), 3) as cancellation_rate,
    round(sum(no_show_trips) * 1.0 / sum(requested_trips), 3) as no_show_rate
from {{ ref('mart_city_monthly') }}
group by city_code
order by completion_rate desc;

-- 3. Average fare, distance and duration per vehicle type (and which earns the most)
select *
from {{ ref('mart_vehicle_type_summary') }}
order by revenue desc;

-- 4. Rider lifetime value and active riders by membership plan
select *
from {{ ref('mart_rider_ltv_by_plan') }}
order by avg_lifetime_value desc;

-- 5. Revenue uplift from surge pricing (multiplier above 1.0)
select
    surge_multiplier,
    sum(trips) as trips,
    sum(revenue) as revenue,
    sum(surge_uplift_usd) as surge_uplift_usd
from {{ ref('mart_surge_impact') }}
group by surge_multiplier
order by surge_multiplier;

-- 6. Trips attributed to the plan a rider held at trip time (SCD2 point-in-time join)
select rider_plan_at_trip, count(*) as trips, sum(fare_usd) as revenue
from {{ ref('fct_trips') }}
group by rider_plan_at_trip
order by revenue desc;
