-- Fails if any trip in the fact table has a zero or negative fare.
select trip_id, fare_usd
from {{ ref('fct_trips') }}
where fare_usd <= 0
