-- Pricing rules must be unique per city and vehicle type (per effective date).
select city_code, vehicle_type, effective_date, count(*) as n
from {{ ref('stg_pricing_rules') }}
group by city_code, vehicle_type, effective_date
having count(*) > 1
