with typed as (
 select *,try_cast(day as date) d,try_cast(amount as decimal(18,2)) money,
 count(*) over(partition by batch,src,id) copies from incoming
)
select *, case
 when coalesce(id,'')='' or coalesce(account,'')='' or coalesce(day,'')='' or
      coalesce(category,'')='' or coalesce(currency,'')='' or coalesce(amount,'')='' then 'REQUIRED'
 when d is null then 'DATE'
 when money is null or not (amount rlike '^-?[0-9]+([.][0-9]{1,2})?$') then 'FORMAT'
 when currency not in ('INR','USD') then 'CURRENCY'
 when money<=0 or money>10000000 then 'LIMIT'
 when not (account rlike '^A(0|[1-9][0-9]?)$') then 'ACCOUNT'
 when copies>1 then 'DUPLICATE' end as rule
from typed
-- RECONCILE
with matched as (
 select batch,id,
 max(d) filter(where src='transactions') as day,
 max(account) filter(where src='transactions') as account,
 max(currency) filter(where src='transactions') as currency,
 max(category) filter(where src='transactions') as category,
 max(money) filter(where src='transactions' and rule is null) tx,
 max(money) filter(where src='settlements' and rule is null) settlement,
 max(money) filter(where src='ledger' and rule is null) book,
 bool_or(rule is not null) invalid,
 count(distinct struct(d,account,currency,category)) > 1 as differences
 from (select *,case when coalesce(id,'')='' then monotonically_increasing_id() end as unmatched from staged)
 group by batch,id,unmatched
)
select batch,id,day,account,currency,category,tx,settlement,book,invalid,
 case when invalid then 'INVALID'
 when tx is null then 'MISSING_TRANSACTION'
 when settlement is null and book is null then 'MISSING_BOTH'
 when settlement is null then 'MISSING_SETTLEMENT'
 when book is null then 'MISSING_LEDGER'
 when differences then 'ATTRIBUTE_MISMATCH'
 when tx<>settlement or tx<>book then 'MISMATCH' else 'OK' end result
from matched
