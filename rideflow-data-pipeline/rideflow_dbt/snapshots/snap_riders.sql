{#
  Slowly Changing Dimension Type 2 for riders.
  Every time a rider's membership plan (or active flag / city) changes, dbt closes the
  old row (dbt_valid_to) and inserts a new one. dim_rider builds on top of this.
#}
{% snapshot snap_riders %}

{{
    config(
        target_schema='SILVER',
        unique_key='rider_id',
        strategy='check',
        check_cols=['membership_plan', 'is_active', 'city_code']
    )
}}

select
    rider_id,
    full_name,
    city_code,
    country,
    signup_date,
    membership_plan,
    is_active
from {{ ref('stg_riders') }}

{% endsnapshot %}
