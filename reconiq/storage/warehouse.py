import os
import sys
from pathlib import Path
import psycopg
from reconiq.pipeline.recon import connect, ROOT


def warehouse():
    password = os.getenv('WAREHOUSE_PASSWORD')
    if not password:
        password = next(line.split('=',1)[1] for line in Path('.env').read_text().splitlines()
                        if line.startswith('WAREHOUSE_PASSWORD='))
    return psycopg.connect(host=os.getenv('WAREHOUSE_HOST','127.0.0.1'),
                           port=os.getenv('WAREHOUSE_PORT','55439'),
                           user='recon',password=password,dbname='recon')


def publish(batch,rev):
    with connect() as db, warehouse() as pg:
        pg.execute((ROOT/'warehouse.sql').read_text(encoding='utf-8-sig'))
        evidence = db.execute("""select maker,rules,created from reports join audit using(batch,rev)
            where batch=? and rev=? and step=2""",[batch,rev]).fetchone()
        if not evidence:
            raise ValueError('Only approved revisions can enter the warehouse')
        identity = pg.execute("""insert into publications values (%s,%s,%s,%s,%s)
               on conflict do nothing returning batch""",(batch,rev,*evidence)).fetchone()
        if not identity:
            saved = pg.execute('select maker,rules,created from publications where batch=%s and rev=%s',
                               (batch,rev)).fetchone()
            if saved != evidence:
                raise ValueError('Conflicting revision')
            return 'Already published'
        days=db.execute("select distinct day from facts where batch=?",[batch]).fetchall()
        with pg.cursor() as cur:
            cur.executemany("""insert into dim_day
                 select d,date_trunc('month',d)::date,extract(year from d),extract(isodow from d)
                 from (values (%s::date)) t(d) on conflict do nothing""",days)
        for table,query,args in [
            ('sources','select src,filename,checksum,arrived from files where batch=?',[batch]),
            ('fact_payment','select src,id,day,account,category,currency,amount from facts where batch=?',[batch]),
            ('events','select step,actor,logged from audit where batch=? and rev=?',[batch,rev]),
            ('items','select id,day,account,currency,category,tx,settlement,book,result from reconciliation where batch=?',[batch]),
            ('rejects','select src,id,rule from quarantine where batch=?',[batch]),
            ('summary','select day,category,currency,records,balance from totals where batch=? and rev=?',[batch,rev])]:
            rows=db.execute(query,args)
            with pg.cursor().copy(f'COPY {table} FROM STDIN') as stream:
                while chunk:=rows.fetchmany(5000):
                    for row in chunk:
                        stream.write_row((batch,rev,*row))
        difference=pg.execute("""with computed as (
              select day,category,currency,count(*) records,sum(tx) balance from items
              where batch=%s and rev=%s and result='OK' group by day,category,currency
            ), saved as (select day,category,currency,records,balance from summary where batch=%s and rev=%s)
            (select * from computed except all select * from saved)
            union all (select * from saved except all select * from computed)""",
            (batch,rev,batch,rev)).fetchone()
        # Independent three-way join at source grain verifies the curated result.
        # A freshly loaded table can lack statistics until autovacuum runs.
        pg.execute('analyze fact_payment')
        pg.execute("set local statement_timeout='60s'")
        mismatch=pg.execute("""with verified as (
            select day,category,currency,count(*) records,sum(amount) balance
            from fact_transactions join fact_settlements using(batch,rev,id,day,account,category,currency,amount)
            join fact_ledger using(batch,rev,id,day,account,category,currency,amount)
            where batch=%s and rev=%s group by day,category,currency
            ), saved as (select day,category,currency,records,balance from summary where batch=%s and rev=%s)
            (select * from verified except all select * from saved)
            union all (select * from saved except all select * from verified)""",
            (batch,rev,batch,rev)).fetchone()
        if difference or mismatch:
            raise ValueError('Warehouse aggregate mismatch')
        return pg.execute('select sum(records),sum(balance) from summary where batch=%s and rev=%s',
                          (batch,rev)).fetchone()


if __name__=='__main__':
    print(publish(sys.argv[1],int(sys.argv[2])))
