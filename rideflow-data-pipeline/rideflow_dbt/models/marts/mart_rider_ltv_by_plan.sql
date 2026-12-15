-- Business question: rider lifetime value and active-rider counts by membership plan.
-- Plan = the rider's current plan (current row of the SCD2 dimension).
with rider_revenue as (
    select
        rider_id,
        count(*) as completed_trips,
        coalesce(sum(fare_usd), 0) as lifetime_revenue
    from {{ ref('fct_trips') }}
    group by rider_id
),

current_riders as (
    select rider_id, membership_plan, is_active
    from {{ ref('dim_rider') }}
    where is_current
)

select
    c.membership_plan,
    count(*) as riders,
    sum(case when c.is_active then 1 else 0 end) as active_riders,
    sum(case when r.rider_id is not null then 1 else 0 end) as riders_with_trips,
    coalesce(sum(r.lifetime_revenue), 0) as total_revenue,
    coalesce(sum(r.lifetime_revenue), 0) / count(*) as avg_lifetime_value
from current_riders c
left join rider_revenue r on c.rider_id = r.rider_id
group by c.membership_plan
