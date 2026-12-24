{{ config(materialized='view') }}

select {{ key('payment_method') }} as payment_method_key, payment_method
from (select distinct payment_method from {{ source('lake','silver_payments') }})
where payment_method is not null
