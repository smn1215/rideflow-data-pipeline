select
    raw:trip.trip_id::number            as trip_id,
    raw:trip.rider_id::number           as rider_id,
    raw:trip.vehicle_id::number         as vehicle_id,
    raw:trip.driver_id::number          as driver_id,
    raw:trip.city_code::string          as city_code,
    raw:trip.vehicle_type::string       as vehicle_type,
    lower(trim(raw:trip.status::string)) as status,
    raw:trip.started_at::timestamp_ntz  as started_at,
    raw:trip.ended_at::timestamp_ntz    as ended_at,
    raw:trip.duration_min::number       as duration_min,
    raw:trip.distance_km::float         as distance_km,
    raw:trip.surge_multiplier::float    as surge_multiplier
from {{ source('bronze', 'bronze_trip_events') }}