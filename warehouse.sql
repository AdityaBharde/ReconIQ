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
