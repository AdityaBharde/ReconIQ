{{ config(unique_key='decision_id', partitioned_by=['day(evaluation_date)']) }}

select decision.decision_id,
       decision.transaction_id, {{ key('decision.transaction_id') }} as transaction_key,
       {{ key('decision.currency') }} as currency_key,
       cast(date_format(decision.evaluated_at, '%Y%m%d') as integer) as date_key,
       cast(decision.evaluated_at as date) as evaluation_date,
       decision.payment_date,
       cast(round(to_unixtime(decision.evaluated_at) * 1000) as bigint) as evaluated_at_ms,
       decision.amount, decision.expected_amount, decision.settlement_amount,
       decision.ledger_amount, decision.settlement_count, decision.ledger_count,
       decision.exposure, decision.outcome, decision.rule, decision.reason, decision.resolved
from {{ source('lake', 'gold_reconciliation_history') }} decision
{% if is_incremental() %}
left join {{ this }} prior on decision.decision_id = prior.decision_id
where prior.decision_id is null
{% endif %}
-- depends_on: {{ ref('fact_transactions') }}
-- depends_on: {{ ref('dim_currency') }}
-- depends_on: {{ ref('dim_date') }}
