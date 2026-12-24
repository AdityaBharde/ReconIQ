{{ config(unique_key='settlement_key', partitioned_by=['day(settlement_date)']) }}

with settlement_changes as (
    select s.*
    from {{ source('lake', 'silver_settlements') }} s
    {% if is_incremental() %}
    left join {{ this }} prior on {{ key('s.source_id') }} = prior.settlement_key
    where prior.event_id is distinct from s.event_id
    {% endif %}
)

select {{ key('s.source_id') }} as settlement_key,
       s.source_id, s.transaction_id, {{ key('s.transaction_id') }} as transaction_key,
       {{ key('s.currency') }} as currency_key,
       cast(date_format(s.created_at, '%Y%m%d') as integer) as date_key,
       cast(s.created_at as date) as settlement_date, cast(round(to_unixtime(s.created_at) * 1000) as bigint) as created_at_ms,
       cast(round(to_unixtime(s.event_at) * 1000) as bigint) as event_at_ms,
       s.amount, s.fee, s.posting_type, s.is_deleted, s.event_id,
       s.source_topic, s.source_partition, s.source_offset
from settlement_changes s
-- depends_on: {{ ref('fact_transactions') }}
-- depends_on: {{ ref('dim_currency') }}
-- depends_on: {{ ref('dim_date') }}
