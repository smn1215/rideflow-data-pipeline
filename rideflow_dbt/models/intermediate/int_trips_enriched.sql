-- One row per trip (every status), enriched with payment, vehicle and pricing information.
-- Silver layer: joins and business rules only, no aggregation.
with trips as (
    select * from {{ ref('stg_trips') }}
),

vehicles as (
    select vehicle_id, in_service as vehicle_in_service
    from {{ ref('stg_vehicles') }}
),

-- stg_payments is already de-duplicated on payment_id; guard the trip grain as well.
payments as (
    select
        trip_id,
        payment_id,
        amount_usd as fare_usd,
        payment_method,
        paid_at
    from {{ ref('stg_payments') }}
    qualify row_number() over (partition by trip_id order by paid_at desc, payment_id desc) = 1
),

-- latest pricing rule per city and vehicle type
pricing as (
    select
        city_code,
        vehicle_type,
        base_fare_usd,
        per_minute_usd,
        per_km_usd
    from {{ ref('stg_pricing_rules') }}
    qualify row_number() over (partition by city_code, vehicle_type order by effective_date desc) = 1
)

select
    t.trip_id,
    t.rider_id,
    t.driver_id,
    t.vehicle_id,
    t.city_code,
    t.vehicle_type,
    t.status,
    t.started_at,
    cast(t.started_at as date) as trip_date,
    t.ended_at,
    t.duration_min,
    t.distance_km,
    t.surge_multiplier,
    (t.surge_multiplier > 1.0) as is_surge,
    v.vehicle_in_service,
    p.payment_id,
    p.fare_usd,
    p.payment_method,
    p.paid_at,
    -- what the pricing rules say the fare should be, including surge
    round(
        (pr.base_fare_usd + pr.per_minute_usd * t.duration_min + pr.per_km_usd * t.distance_km)
        * t.surge_multiplier,
        2
    ) as expected_fare_usd
from trips t
left join vehicles v on t.vehicle_id = v.vehicle_id
left join payments p on t.trip_id = p.trip_id
left join pricing pr on t.city_code = pr.city_code and t.vehicle_type = pr.vehicle_type
