-- Are surge rules applied correctly? Every paid trip should cost what the pricing rules
-- (base + per-minute + per-km, times the surge multiplier) say it should, within 5 cents.
select trip_id, fare_usd, expected_fare_usd, surge_multiplier
from {{ ref('fct_trips') }}
where fare_usd is not null
  and abs(fare_usd - expected_fare_usd) > 0.05
