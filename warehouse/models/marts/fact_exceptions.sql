{{ config(materialized='view') }}

select history.decision_id, history.transaction_key, history.transaction_id,
       history.currency_key, history.date_key, history.payment_date, history.evaluation_date,
       history.evaluated_at_ms, history.exposure, history.outcome, history.rule, history.reason,
       history.resolved
from {{ ref('fact_reconciliation') }} history
inner join {{ source('lake', 'gold_exceptions') }} outstanding
    on history.decision_id = outstanding.decision_id
