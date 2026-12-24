{{ config(materialized='view') }}

select cast(date_format(cast(calendar_date as timestamp), '%Y%m%d') as integer) as date_key,
       calendar_date, year(calendar_date) as calendar_year,
       month(calendar_date) as calendar_month, day_of_week(calendar_date) as iso_weekday
from (
    select cast(created_at as date) as calendar_date
    from {{ source('lake','silver_payments') }}
    union
    select cast(created_at as date)
    from {{ source('lake','silver_settlements') }}
    union
    select cast(evaluated_at as date)
    from {{ source('lake','gold_reconciliation_history') }}
) dates
where calendar_date is not null
