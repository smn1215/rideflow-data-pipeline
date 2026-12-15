select
    vehicle_id,
    vehicle_type,
    city_code,
    assigned_driver_id as driver_id,
    in_service,
    case when in_service then 'in_service' else 'out_of_service' end as service_status
from {{ ref('stg_vehicles') }}
