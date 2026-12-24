{{ config(unique_key='transaction_key', partitioned_by=['day(payment_date)']) }}

with payment_changes as (
    select p.*
    from {{ source('lake', 'silver_payments') }} p
    {% if is_incremental() %}
    left join {{ this }} prior on {{ key('p.source_id') }} = prior.transaction_key
    where prior.event_id is distinct from p.event_id
    {% endif %}
)

select {{ key('p.source_id') }} as transaction_key,
       p.source_id, p.transaction_id, p.merchant_id, merchant.merchant_key,
       {{ key('p.payment_method') }} as payment_method_key,
       {{ key('p.currency') }} as currency_key,
       cast(date_format(p.created_at, '%Y%m%d') as integer) as date_key,
       cast(p.created_at as date) as payment_date, cast(round(to_unixtime(p.created_at) * 1000) as bigint) as created_at_ms,
       cast(round(to_unixtime(p.event_at) * 1000) as bigint) as event_at_ms,
       p.amount, p.status, p.is_deleted, p.event_id,
       p.source_topic, p.source_partition, p.source_offset
from payment_changes p
left join {{ ref('dim_merchant') }} merchant
    on merchant.merchant_id = p.merchant_id and merchant.is_current
-- Build the relationship dimensions before testing the fact.
-- depends_on: {{ ref('dim_date') }}
-- depends_on: {{ ref('dim_currency') }}
-- depends_on: {{ ref('dim_payment_method') }}
