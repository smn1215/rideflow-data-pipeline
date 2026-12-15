select
    city_code,
    vehicle_type,
    base_fare_usd,
    per_minute_usd,
    per_km_usd,
    effective_date,
    _source_file,
    _loaded_at
from {{ source('bronze', 'bronze_pricing_rules') }}