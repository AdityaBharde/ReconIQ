with versions as (
    select merchant_id, observed_from, observed_to,
           lead(observed_from) over (
               partition by merchant_id order by observed_from, merchant_key
           ) as next_observation
    from {{ ref('dim_merchant') }}
)
select *
from versions
where observed_from >= observed_to
   or (next_observation is not null and (observed_to is null or observed_to > next_observation))
