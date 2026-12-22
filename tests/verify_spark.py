"""Independently verify matched totals from raw Parquet with Spark SQL."""
import sys
import re
from pathlib import Path
from pyspark.sql import SparkSession
from reconiq.pipeline.recon import connect, SOURCES


def verify(batch):
    if not re.fullmatch('[a-zA-Z0-9_-]+',batch):
        raise ValueError('Invalid batch')
    spark=SparkSession.builder.master('local[2]').appName('ReconIQ').config(
        'spark.sql.shuffle.partitions','4').config('spark.ui.enabled','false').getOrCreate()
    try:
        for src in SOURCES:
            path=Path('work/layers')/batch/'raw'/src
            spark.read.parquet(path.resolve().as_uri()).createOrReplaceTempView(src)
            spark.sql(f"""
              with cleaned as (
                select trim(id) id,trim(account) account,trim(day) as dt,trim(category) category,
                trim(currency) currency,trim(amount) raw_amount,
                count(*) over(partition by trim(id)) copies from {src})
              select id,account,try_cast(dt as date) as business_day,category,currency,
                     try_cast(raw_amount as decimal(18,2)) amount
              from cleaned where copies=1 and id<>'' and category<>'' and currency in ('INR','USD')
              and account rlike '^A(0|[1-9][0-9]?)$'
              and raw_amount rlike '^[0-9]+([.][0-9]{{1,2}})?$'
              and try_cast(raw_amount as decimal(18,2)) between 0.01 and 10000000
            """).createOrReplaceTempView('clean_'+src)
        totals=spark.sql("""
            select business_day,category,currency,count(*),sum(amount)
            from clean_transactions
            inner join clean_settlements using(id,account,business_day,category,currency,amount)
            inner join clean_ledger using(id,account,business_day,category,currency,amount)
            group by business_day,category,currency order by business_day,category,currency
        """).collect()
        with connect() as db:
            expected=db.execute("""select day,category,currency,records,balance from totals
                where batch=? and rev=1 order by day,category,currency""",[batch]).fetchall()
            if not expected or list(map(tuple,totals))!=expected:
                raise ValueError('Spark totals differ or reference snapshot absent')
        print('Verified',len(totals),'groups and',sum(row[3] for row in totals),'payments')
    finally:
        spark.stop()


if __name__=='__main__':
    verify(sys.argv[1])
