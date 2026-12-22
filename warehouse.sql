create table if not exists publications(batch text,rev int,maker text,rules text,created timestamp,primary key(batch,rev));
create table if not exists sources(batch text,rev int,src text,filename text,checksum text,arrived timestamp,primary key(batch,rev,src),foreign key(batch,rev) references publications);
create table if not exists events(batch text,rev int,step int,actor text,logged timestamp,primary key(batch,rev,step),foreign key(batch,rev) references publications);
create table if not exists items(batch text,rev int,id text,day date,account text,currency text,category text,tx numeric(18,2),settlement numeric(18,2),book numeric(18,2),result text,foreign key(batch,rev) references publications);
create index if not exists item_lookup on items(batch,rev,id);
create table if not exists rejects(batch text,rev int,src text,id text,rule text,foreign key(batch,rev) references publications);
create table if not exists summary(batch text,rev int,day date,category text,currency text,records bigint,balance numeric(28,2),primary key(batch,rev,day,category,currency),foreign key(batch,rev) references publications);
create or replace function block_changes() returns trigger language plpgsql as $$
begin
  raise exception 'Approved snapshots are append only';
end $$;
do $$
declare t text;
begin
 foreach t in array array['publications','sources','events','items','rejects','summary'] loop
 execute format('create or replace trigger protect before update or delete or truncate on %I for each statement execute function block_changes()',t);
 end loop;
end $$;
create table if not exists dim_account(account text primary key, account_no int unique not null);
insert into dim_account select 'A'||n,n from generate_series(0,99) n on conflict do nothing;
create table if not exists dim_day(day date primary key, month_start date not null, year_no int not null, weekday_no smallint not null);
create table if not exists fact_payment(
  batch text,rev int,src text check(src in ('transactions','settlements','ledger')),
  id text,day date not null references dim_day,account text not null references dim_account,
  category text not null,currency text not null,amount numeric(18,2) not null check(amount>0),
  primary key(batch,rev,src,id),foreign key(batch,rev,src) references sources
);
create or replace view fact_transactions as select * from fact_payment where src='transactions';
create or replace view fact_settlements as select * from fact_payment where src='settlements';
create or replace view fact_ledger as select * from fact_payment where src='ledger';
create or replace view exception_summary as
 select batch,rev,'payments'::text as scope,result as classification,count(*) as records
 from items group by batch,rev,result
 union all
 select batch,rev,src,rule,count(*) from rejects group by batch,rev,src,rule;
create or replace trigger protect before update or delete or truncate on fact_payment
  for each statement execute function block_changes();
