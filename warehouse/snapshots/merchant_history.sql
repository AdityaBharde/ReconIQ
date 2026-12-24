{% snapshot merchant_history %}
{{
    config(
        target_schema=target.schema,
        unique_key='merchant_id',
        strategy='check',
        check_cols=['merchant_name'],
        invalidate_hard_deletes=False
    )
}}
select merchant_id, merchant_name
from {{ ref('stg_merchants') }}
{% endsnapshot %}
