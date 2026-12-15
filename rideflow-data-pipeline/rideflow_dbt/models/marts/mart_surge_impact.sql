-- Business question: revenue uplift from surge multipliers above 1.0.
-- surge_uplift_usd = what was charged minus what the same trip would have cost at 1.0x.
select
    city_code,
    surge_multiplier,
    count(*) as trips,
    coalesce(sum(fare_usd), 0) as revenue,
    avg(fare_usd) as avg_fare,
    coalesce(sum(fare_usd - fare_usd / surge_multiplier), 0) as surge_uplift_usd
from {{ ref('fct_trips') }}
group by city_code, surge_multiplier
