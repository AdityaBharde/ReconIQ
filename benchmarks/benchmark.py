import json
import platform
import statistics
import sys
import time
from pathlib import Path
from reconiq.pipeline import recon
from reconiq.data.generate import generate


def benchmark(n):
    batch = f'spark{n}'
    folder = Path('work/input')/batch
    generate(folder,n)
    with recon.connect() as db:
        start = time.perf_counter()
        info = recon.run(db,batch,folder,'demo-maker')
        elapsed = time.perf_counter()-start
        if not isinstance(info,dict):
            raise ValueError('Use a clean work directory for a fresh benchmark')
        assert info['results']==dict(OK=n-12,INVALID=9,MISSING_LEDGER=1,MISSING_SETTLEMENT=1,MISMATCH=1)
        assert sum(row[2] for row in info['source_total_rejected'])==11
        info.update(spark=__import__('pyspark').__version__,wall_seconds=elapsed,wall_rows_per_second=int(3*n/elapsed),
                    environment=platform.platform(),python=platform.python_version(),duckdb=recon.duckdb.__version__)
        old = """select day,category,currency,sum(tx),count(*) from reconciliation
            where result='OK' and batch=? group by all order by all"""
        new = """select day,category,currency,balance,records from totals
            where batch=? and rev=1 order by all"""
        def measure(sql):
            times=[]
            for _ in range(8):
                start=time.perf_counter()
                rows=db.execute(sql,[batch]).fetchall()
                times.append(time.perf_counter()-start)
            return rows, statistics.median(times[1:])*1000
        a,info['aggregate_ms']=measure(old)
        b,info['snapshot_ms']=measure(new)
        assert a==b and sum(x[4] for x in a)==n-12
        info['balance']=str(sum(x[3] for x in a))
        print(json.dumps(info,indent=2),flush=True)
        Path(batch+'.json').write_text(json.dumps(info,indent=2))
        

if __name__=='__main__':
    benchmark(int(sys.argv[1]))
