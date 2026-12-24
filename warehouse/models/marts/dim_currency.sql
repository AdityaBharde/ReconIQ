{{ config(materialized='view') }}

select {{ key('currency') }} as currency_key, currency
from (
    select currency from {{ source('lake','silver_payments') }}
    union
    select currency from {{ source('lake','silver_settlements') }}
    union
    select currency from {{ source('lake','gold_reconciliation_history') }}
) currencies
where currency is not null
