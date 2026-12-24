with ranked as (
    select merchant_id, merchant_name,
           row_number() over (
               partition by merchant_id order by event_at desc, source_id desc
           ) as observation
    from {{ source('lake', 'silver_payments') }}
    where not is_deleted and merchant_id is not null
)
select merchant_id, merchant_name
from ranked
where observation = 1
