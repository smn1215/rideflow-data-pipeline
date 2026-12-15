-- Silver clean-up of the intentionally dirty payments file:
--   * amount stored as STRING          -> safe cast; null and non-positive amounts are dropped
--   * duplicate payment_id rows        -> keep one (valid rows are chosen first, so a good copy
--                                         is never lost because its duplicate was negative)
--   * currency spelled USD/US$/Usd/usd -> normalised to 'USD'
--   * payment_method spelled differently ('credit-card', 'CARD ', null) -> standardised
with valid as (
    select *
    from {{ source('bronze', 'bronze_payments') }}
    where try_to_decimal(amount_usd, 10, 2) > 0
),

deduped as (
    select
        *,
        row_number() over (partition by payment_id order by _loaded_at desc) as rn
    from valid
)

select
    payment_id,
    trip_id,
    rider_id,
    try_to_decimal(amount_usd, 10, 2) as amount_usd,
    case
        when upper(trim(currency)) in ('USD', 'US$') then 'USD'
        else upper(nullif(trim(currency), ''))
    end as currency,
    case
        when nullif(trim(payment_method), '') is null then 'unknown'
        when lower(trim(payment_method)) in ('card', 'credit-card', 'credit_card') then 'card'
        else lower(trim(payment_method))
    end as payment_method,
    try_to_timestamp_ntz(paid_at) as paid_at,
    status
from deduped
where rn = 1
