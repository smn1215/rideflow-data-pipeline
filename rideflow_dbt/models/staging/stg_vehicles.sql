select
    vehicle_id,
    vehicle_type,
    city_code,
    assigned_driver_id,
    in_service,
    _source_file,
    _loaded_at
from {{ source('bronze', 'bronze_vehicles') }}