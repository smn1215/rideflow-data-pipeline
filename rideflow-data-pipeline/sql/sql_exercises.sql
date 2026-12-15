USE DATABASE RIDEFLOW;
USE SCHEMA BRONZE;
USE WAREHOUSE RIDEFLOW_WH;

--q1
select 'riders' as tbl, count(*) from bronze_riders
union all select 'drivers', count(*) from bronze_drivers
union all select 'vehicles', count(*) from bronze_vehicles
union all select 'payments', count(*) from bronze_payments
union all select 'trip_events', count(*) from bronze_trip_events
union all select 'pricing_rules', count(*) from bronze_pricing_rules;

--q2
select distinct city_code from bronze_riders union
select distinct city_code from bronze_drivers union
select distinct city_code from bronze_vehicles;

--q3
select rider_id, full_name from bronze_riders order by signup_date desc limit 10;

--q4
select membership_plan, count(*) as rider_count from bronze_riders group by membership_plan order by rider_count desc;

--q5
select vehicle_type, city_code, count(*) as vehicle_count from bronze_vehicles group by vehicle_type, city_code order by city_code, vehicle_type;

--q6
select
    raw:trip.trip_id::number      as trip_id,
    raw:trip.city_code::string    as city_code,
    raw:trip.status::string       as status,
    raw:trip.distance_km::float   as distance_km
from bronze_trip_events
limit 20;

--q7
select raw:trip.status::string as status, count(*) as event_count from bronze_trip_events group by status order by event_count desc;

--q8
select raw:trip.vehicle_type::string as vehicle_type, avg(raw:trip.distance_km::float) as avg_distance_km
from bronze_trip_events where raw:trip.status::string = 'completed' group by vehicle_type order by avg_distance_km desc;

--q9
select
    raw:trip.trip_id::number           as trip_id,
    raw:trip.city_code::string         as city_code,
    raw:trip.surge_multiplier::float   as surge_multiplier
from bronze_trip_events
where raw:trip.surge_multiplier::float > 1.0
order by surge_multiplier desc;

--q10
select raw:device.platform::string as platform, count(*) as event_count
from bronze_trip_events
group by platform
order by event_count desc;

--q11
select count(*) as bad_amount_count
from bronze_payments
where amount_usd is null
   or try_to_decimal(amount_usd, 10, 2) is null;

--q12
select payment_id, count(*) as occurrences
from bronze_payments
group by payment_id
having count(*) > 1
order by occurrences desc;

--q13
select payment_id, trip_id, amount_usd
from bronze_payments
where try_to_decimal(amount_usd, 10, 2) < 0;

--q14
select distinct currency
from bronze_payments
order by currency;

--q15
select
    v.vehicle_id,
    v.vehicle_type,
    v.city_code,
    d.full_name as driver_name
from bronze_vehicles v
join bronze_drivers d on v.assigned_driver_id = d.driver_id
where v.vehicle_type in ('car_economy', 'car_premium')
order by v.city_code, v.vehicle_type;

-- 16
select raw:trip.city_code::string as city_code, count(*) as completed_trips
from bronze_trip_events
where raw:trip.status::string = 'completed'
group by raw:trip.city_code::string;

-- 17
select trip_id, try_to_decimal(amount_usd,10,2) as clean_amount
from bronze_payments;

select sum(try_to_decimal(amount_usd,10,2)) as total_valid_revenue
from bronze_payments
where try_to_decimal(amount_usd,10,2) > 0;

-- 18
select raw:trip.vehicle_type::string as vehicle_type,
       count(*) as completed_trips,
       rank() over (order by count(*) desc) as trip_rank
from bronze_trip_events
where raw:trip.status::string = 'completed'
group by raw:trip.vehicle_type::string;

-- 19
select trip_date, count(*) as daily_completed,
       sum(count(*)) over (order by trip_date) as running_total
from (
  select raw:trip.started_at::date as trip_date
  from bronze_trip_events
  where raw:trip.status::string = 'completed'
)
group by trip_date
order by trip_date;

-- 20
select raw:trip.city_code::string as city_code,
       raw:trip.started_at::date as trip_date,
       sum(try_to_decimal(p.amount_usd,10,2)) as revenue
from bronze_trip_events t
join bronze_payments p
  on p.trip_id = t.raw:trip.trip_id::number
where t.raw:trip.status::string = 'completed'
  and try_to_decimal(p.amount_usd,10,2) > 0
group by raw:trip.city_code::string, raw:trip.started_at::date
order by trip_date;