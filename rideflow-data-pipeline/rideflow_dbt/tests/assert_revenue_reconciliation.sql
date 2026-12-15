-- Gold revenue must equal the Silver payments it was built from (completed trips only),
-- and the daily aggregate must equal the trip-level fact. Returns a row if either differs.
with silver as (
    select sum(p.amount_usd) as revenue
    from {{ ref('stg_payments') }} p
    inner join {{ ref('stg_trips') }} t on p.trip_id = t.trip_id
    where t.status = 'completed'
),

fact as (
    select sum(fare_usd) as revenue from {{ ref('fct_trips') }}
),

daily as (
    select sum(revenue) as revenue from {{ ref('fct_daily_revenue') }}
)

select
    silver.revenue as silver_revenue,
    fact.revenue as fact_revenue,
    daily.revenue as daily_revenue
from silver, fact, daily
where abs(silver.revenue - fact.revenue) > 0.01
   or abs(fact.revenue - daily.revenue) > 0.01
