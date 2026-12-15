-- SCD Type 2 rider dimension, built on the snap_riders snapshot.
--   valid_from / valid_to / is_current describe when each version of the rider was true.
--   The first version of every rider is back-dated to 1900-01-01: the source CSV has no
--   history, so the plan we first saw is assumed to hold for all earlier trips. Later
--   versions start when the snapshot detected the change.
with versions as (
    select
        rider_id,
        full_name,
        city_code,
        country,
        signup_date,
        membership_plan,
        is_active,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (partition by rider_id order by dbt_valid_from) as version_number
    from {{ ref('snap_riders') }}
),

dated as (
    select
        *,
        case
            when version_number = 1 then cast('1900-01-01' as timestamp)
            else dbt_valid_from
        end as valid_from
    from versions
)

select
    md5(cast(rider_id as varchar) || '|' || cast(valid_from as varchar)) as rider_key,
    rider_id,
    full_name,
    city_code,
    country,
    signup_date,
    membership_plan,
    is_active,
    valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to is null as is_current
from dated
