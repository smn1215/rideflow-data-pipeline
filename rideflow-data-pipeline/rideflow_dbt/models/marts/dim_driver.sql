select
    driver_id,
    full_name,
    city_code,
    onboard_date,
    rating,
    status
from {{ ref('stg_drivers') }}
