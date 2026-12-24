{{ config(materialized='view') }}

select dbt_scd_id as merchant_key, merchant_id, merchant_name,
       dbt_valid_from as observed_from, dbt_valid_to as observed_to,
       dbt_valid_to is null as is_current
from {{ ref('merchant_history') }}
