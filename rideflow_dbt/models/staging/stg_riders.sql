with source as (
    select * from {{ source('bronze', 'bronze_riders') }}
)

select * 
from source
qualify row_number() over (partition by rider_id order by 1) = 1