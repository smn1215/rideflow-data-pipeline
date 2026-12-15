select
    driver_id,
    full_name,
    city_code,
    onboard_date,
    rating,
    status,
    _source_file,
    _loaded_at
from {{ source('bronze', 'bronze_drivers') }}