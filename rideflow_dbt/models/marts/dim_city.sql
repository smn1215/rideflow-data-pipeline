-- Conformed city dimension (city_code, name, country, timezone) from the reference seed.
select
    city_code,
    city_name,
    country,
    timezone
from {{ ref('city_reference') }}
