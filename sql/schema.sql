create table if not exists batches(batch varchar primary key, started timestamp, status varchar, seconds double, error varchar);
create table if not exists files(batch varchar, src varchar, filename varchar, checksum varchar, arrived timestamp, primary key(batch,src));
create table if not exists accounts as select 'A'||i account from range(100) t(i);
create table if not exists dates(day date primary key);
create table if not exists reports(batch varchar, rev int, maker varchar, rules varchar, created timestamp, primary key(batch,rev));
create table if not exists audit(batch varchar, rev int, step int, actor varchar, logged timestamp, primary key(batch,rev,step));
create table if not exists totals(batch varchar, rev int, day date, category varchar, currency varchar, records bigint, balance decimal(28,2));
create table if not exists engines(batch varchar primary key,engine varchar);
