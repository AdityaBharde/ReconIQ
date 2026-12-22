create or replace temp table staged as
with typed as (
 select *, try_cast(day as date) d, try_cast(amount as decimal(18,2)) money,
 count(*) over(partition by src,id) copies from incoming
)
select *, case
 when least(length(coalesce(id,'')),length(coalesce(account,'')),length(coalesce(day,'')),
 length(coalesce(category,'')),length(coalesce(currency,'')),length(coalesce(amount,'')))=0 then 'REQUIRED'
 when d is null then 'DATE'
 when money is null or not regexp_full_match(amount,'-?[0-9]+([.][0-9]{1,2})?') then 'FORMAT'
 when currency not in ('INR','USD') then 'CURRENCY'
 when money<=0 or money>10000000 then 'LIMIT'
 when account not in (select account from accounts) then 'ACCOUNT'
 when copies>1 then 'DUPLICATE' end as rule
from typed;
create table if not exists standardized as select * from staged limit 0;
insert into standardized select * from staged;
insert or ignore into dates select distinct d from staged where d is not null;
create or replace view quarantine as select * from standardized where rule is not null;
create or replace view facts as select batch,src,id,account,d as day,category,currency,money as amount
 from standardized where rule is null;
-- Each source should have one row per (batch, id). Compare attributes
-- after matching so an invalid date or account cannot split an ID.
create or replace temp table matched as
select batch, id,
 max(d) filter(src='transactions') as day,
 max(account) filter(src='transactions') as account,
 max(currency) filter(src='transactions') as currency,
 max(category) filter(src='transactions') as category,
 max(money) filter(src='transactions' and rule is null) tx,
 max(money) filter(src='settlements' and rule is null) settlement,
 max(money) filter(src='ledger' and rule is null) book,
 bool_or(rule is not null) invalid,
 count(distinct (d,account,currency,category)) > 1 as attributes_differ
from staged
group by batch, id;
create or replace temp table classified as
select * exclude (attributes_differ), case when invalid then 'INVALID'
 when tx is null then 'MISSING_TRANSACTION'
 when settlement is null and book is null then 'MISSING_BOTH'
 when settlement is null then 'MISSING_SETTLEMENT'
 when book is null then 'MISSING_LEDGER'
 when attributes_differ then 'ATTRIBUTE_MISMATCH'
 when tx<>settlement or tx<>book then 'MISMATCH' else 'OK' end as result
from matched;
create table if not exists reconciliation as select * from classified limit 0;
insert into reconciliation select * from classified;


