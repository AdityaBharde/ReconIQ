import csv
import json
from datetime import datetime,timezone
import hashlib
import re
import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2] / 'sql'
SOURCES = ('transactions','settlements','ledger')
RULES = {
    'REQUIRED': 'A field is blank. Check the original row for missing values.',
    'DATE': 'Date parsing failed. Check the business date.',
    'FORMAT': 'Amount must be numeric with up to two decimal places. Check precision.',
    'CURRENCY': 'Only INR and USD are accepted. Verify the source currency.',
    'LIMIT': 'Amount must be positive and at most 10000000. Verify units.',
    'ACCOUNT': 'Account is absent from A0 through A99. Check the account mapping.',
    'DUPLICATE': 'Repeated identifier in this source. Compare all copies before resubmitting.',
    'INVALID': 'One or more rows failed validation. Inspect quarantine.',
    'ATTRIBUTE_MISMATCH': 'Compare account, date, category and currency across sources.',
    'MISMATCH': 'Amounts differ. Compare tx, settlement and book with original postings.'
}


def connect():
    Path('work').mkdir(exist_ok=True)
    db = duckdb.connect('work/recon.db')
    db.execute((ROOT/'schema.sql').read_text())
    return db


def actor_id(actor):
    if not actor.strip():
        raise ValueError('Identity required')
    return actor.strip().casefold()


def draft(db, batch, actor):
    actor = actor_id(actor)
    rev = db.execute('select coalesce(max(rev),0)+1 from reports where batch=?',[batch]).fetchone()[0]
    db.execute("insert into reports values (?,?,?,'v1',now())",[batch,rev,actor])
    db.execute('insert into audit values (?,?,0,?,now())',[batch,rev,actor])
    db.execute("""insert into totals select batch,?,day,category,currency,count(*),sum(tx)
                  from reconciliation where batch=? and result='OK' group by all""",[rev,batch])
    return rev


def reference(db,batch,manifest,raw):
    db.execute('drop table if exists incoming')
    db.execute("""create temp table incoming(batch varchar,src varchar,id varchar,account varchar,
                day varchar,category varchar,currency varchar,amount varchar)""")
    for src,path,digest in manifest:
        reader = 'read_parquet($1)' if path.suffix=='.parquet' else 'read_csv($1,header=true,all_varchar=true)'
        db.execute(f'copy (select * from {reader}) to $2 (format parquet)',[str(path),str(raw/(src+'.parquet'))])
        if hashlib.sha256(path.read_bytes()).hexdigest()!=digest:
            raise ValueError('Source changed during processing')
        fields = ','.join(f'trim(cast({c} as varchar))' for c in 'id account day category currency amount'.split())
        db.execute(f'insert into incoming select ?,?,{fields} from read_parquet(?)',
                   [batch,src,str(raw/(src+'.parquet'))])
    db.execute((ROOT/'pipeline.sql').read_text())


def alert(batch,exc):
    path=Path('work/alerts.jsonl')
    path.parent.mkdir(exist_ok=True)
    with path.open('a',encoding='utf8') as out:
        out.write(json.dumps(dict(batch=batch,time=datetime.now(timezone.utc).isoformat(),
                                  severity='ERROR',error=type(exc).__name__,detail=str(exc)[:500]))+'\n')


def run(db,batch,folder,actor,interrupt=False,engine='spark'):
    try:
        return process(db,batch,folder,actor,interrupt,engine)
    except Exception as exc:
        alert(batch,exc)
        raise


def process(db,batch,folder,actor,interrupt,engine):
    if not re.fullmatch('[a-zA-Z0-9_-]+',batch):
        raise ValueError('Invalid batch')
    start = time.perf_counter()
    manifest = []
    for src in SOURCES:
        paths = [Path(folder)/(src+ext) for ext in ('.csv','.parquet')]
        found = [p for p in paths if p.is_file()]
        if len(found) != 1:
            raise ValueError(f'Expected exactly one CSV or Parquet file for {src}')
        path = found[0]
        manifest.append((src,path,hashlib.sha256(path.read_bytes()).hexdigest()))
    old = db.execute('select status from batches where batch=?',[batch]).fetchone()
    if old:
        saved = dict(db.execute('select src,checksum from files where batch=?',[batch]).fetchall())
        if saved != {s:h for s,p,h in manifest}:
            raise ValueError('Changed input requires a new batch ID')
        if old[0]=='DONE':
            stored=db.execute('select engine from engines where batch=?',[batch]).fetchone()
            if (stored or ('reference',))[0]!=engine:
                raise ValueError('Engine differs. Supply a new batch ID.')
            return 'Already processed'
        db.execute("update batches set status='RUNNING',started=now(),error=null where batch=?",[batch])
    else:
        db.begin()
        db.execute("insert into batches values (?,now(),'RUNNING',null,null)",[batch])
        for src,path,digest in manifest:
            db.execute('insert into files values (?,?,?,?,now())',[batch,src,path.name,digest])
        db.commit()
    db.begin()
    try:
        if engine == "spark":
            from reconiq.pipeline.etl import transform
            transform(db,batch,manifest)
        elif engine == "reference":
            raw = Path('work/raw')/batch
            raw.mkdir(parents=True,exist_ok=True)
            reference(db,batch,manifest,raw)
        else:
            raise ValueError("Unknown engine")
        db.execute("insert into engines values (?,?)",[batch,engine])
        draft(db,batch,actor)
        if interrupt:
            raise RuntimeError('Simulated interruption')
        db.execute("update batches set status='DONE',seconds=? where batch=?",[time.perf_counter()-start,batch])
        db.commit()
    except Exception as exc:
        db.rollback()
        db.execute("update batches set status='FAILED',error=?,seconds=? where batch=?",[str(exc),time.perf_counter()-start,batch])
        raise
    return status(db,batch)


def status(db,batch):
    info = db.execute('select status,seconds,error from batches where batch=?',[batch]).fetchone()
    if not info or info[0]!='DONE':
        return info
    rows = db.execute('select src,count(*),count(rule) from standardized where batch=? group by src order by src',[batch]).fetchall()
    issues = db.execute('select result,count(*) from reconciliation where batch=? group by result',[batch]).fetchall()
    engine=db.execute('select engine from engines where batch=?',[batch]).fetchone()
    return dict(engine=(engine or ('reference',))[0],seconds=info[1],rows_per_second=int(sum(r[1] for r in rows)/info[1]),
                source_total_rejected=rows,results=dict(issues),
                history=db.execute('select rev,step,actor from audit where batch=? order by rev,step',[batch]).fetchall())


def transition(db,batch,rev,actor,step):
    actor = actor_id(actor)
    row = db.execute('select maker from reports where batch=? and rev=?',[batch,rev]).fetchone()
    if not row or row[0]==actor or step not in (1,2):
        raise ValueError('A separate checker is required')
    db.execute("""insert into audit select ?,?,?,?,now() where exists
               (select 1 from audit where batch=? and rev=? and step=?) returning step""",
               [batch,rev,step,actor,batch,rev,step-1])
    if not db.fetchone():
        raise ValueError('Missing previous step')
    return 'Reviewed' if step==1 else 'Approved'


def export(db,batch,rev):
    if not db.execute('select 1 from audit where batch=? and rev=? and step=2',[batch,rev]).fetchone():
        raise ValueError('Approval required')
    path = Path('work')/f'{batch}-v{int(rev)}.csv'
    result = db.execute("""select t.*,r.rules from totals t join reports r using(batch,rev)
                         where t.batch=? and t.rev=? order by day,category,currency""",[batch,rev])
    with path.open('w',newline='') as f:
        out = csv.writer(f)
        out.writerow([c[0] for c in result.description])
        out.writerows(result.fetchall())
    with path.with_name(path.stem+'-exceptions.csv').open('w',newline='') as f:
        out=csv.writer(f)
        out.writerow(['batch','revision','scope','classification','count'])
        out.writerows(db.execute('''select batch,?,'payments',result,count(*) from reconciliation
            where batch=? group by batch,result union all
            select batch,?,src,coalesce(rule,'VALID'),count(*) from standardized
            where batch=? group by batch,src,rule order by 3,4''',[rev,batch,rev,batch]).fetchall())
    return path


def explain(db,batch,key):
    if not db.execute("select 1 from batches where batch=? and status='DONE'",[batch]).fetchone():
        return 'Insufficient evidence'
    rows = db.execute("""select src,rule from quarantine where batch=? and id=?
                       union select 'reconciliation',result from reconciliation
                       where batch=? and id=? and result<>'OK'""",[batch,key,batch,key]).fetchall()
    return '\n'.join(f'{batch} {key} {src} v1 {rule}: {RULES.get(rule,"Inspect the corresponding source files.")}'
                     for src,rule in rows) or 'Insufficient evidence'


def revise(db,batch,actor):
    if not db.execute("select 1 from batches where batch=? and status='DONE'",[batch]).fetchone():
        raise ValueError('Unknown batch')
    db.begin()
    try:
        rev = draft(db,batch,actor)
        db.commit()
        return rev
    except Exception:
        db.rollback()
        raise


if __name__=='__main__':
    commands = dict(run=run,status=status,explain=explain,revise=revise,export=export,
                    review=lambda *args: transition(*args,1),approve=lambda *args: transition(*args,2))
    from reconiq.security.identity import check_cli
    check_cli(sys.argv[1:])
    with connect() as db:
        print(commands[sys.argv[1]](db,*sys.argv[2:]))
