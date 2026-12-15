-- Grain: one completed trip.
-- Each trip is attributed to the membership plan the rider held when the trip started
-- (point-in-time join to the SCD2 dim_rider).
-- fare_usd is null for the few completed trips whose payment was null or negative in the
-- source; expected_fare_usd (from the pricing rules) is kept alongside for comparison.
with trips as (
    select * from {{ ref('int_trips_enriched') }}
    where status = 'completed'
),

riders as (
    select * from {{ ref('dim_rider') }}
)

select
    t.trip_id,
    r.rider_key,
    t.rider_id,
    t.driver_id,
    t.vehicle_id,
    t.city_code,
    t.vehicle_type,
    t.trip_date as date_day,
    r.membership_plan as rider_plan_at_trip,
    t.started_at,
    t.ended_at,
    t.duration_min,
    t.distance_km,
    t.surge_multiplier,
    t.is_surge,
    t.payment_id,
    t.payment_method,
    t.fare_usd,
    t.expected_fare_usd,
    t.fare_usd is not null as has_valid_payment
from trips t
left join riders r
    on t.rider_id = r.rider_id
    and t.started_at >= r.valid_from
    and (r.valid_to is null or t.started_at < r.valid_to)
