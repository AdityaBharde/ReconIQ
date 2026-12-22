"""Read-only local investigation API. No approval or balance mutation routes."""
import os
from datetime import date
import httpx
import duckdb
from fastapi import FastAPI, HTTPException
from recon import explain, status
from warehouse import warehouse

app = FastAPI(title='ReconIQ',version='1.0')


@app.get('/batches/{batch}')
def metrics(batch: str):
    with duckdb.connect('work/recon.db',read_only=True) as db:
        return status(db,batch) or {'state':'unknown'}


@app.get('/batches/{batch}/exceptions/{key}')
def investigate(batch: str,key: str):
    with duckdb.connect('work/recon.db',read_only=True) as db:
        evidence=explain(db,batch,key)
        if evidence=='Insufficient evidence':
            return {'evidence':evidence}
        rows=db.execute("""select src,day,account,category,currency,amount,rule
            from standardized where batch=? and id=? order by src limit 20""",[batch,key]).fetchall()
    return {'evidence':evidence,'fields':['source','day','account','category','currency','amount','rule'],
            'records':rows,'cause':'Unconfirmed. Human investigation required.'}


@app.get('/reports/{batch}/{revision}')
def report(batch: str,revision: int,day: date | None=None,category: str | None=None,currency: str | None=None):
    with warehouse() as pg:
        rows=pg.execute("""select day,category,currency,records,balance::text from summary
            where batch=%s and rev=%s and day=coalesce(%s,day) and category=coalesce(%s,category)
            and currency=coalesce(%s,currency) order by day,category,currency""",
            (batch,revision,day,category,currency)).fetchall()
        if not pg.execute('select 1 from publications where batch=%s and rev=%s',(batch,revision)).fetchone():
            raise HTTPException(404,'No published report')
        return {'columns':['date','category','currency','count','balance'],'rows':rows}


@app.get('/reports/{batch}/{revision}/lineage/{key}')
def lineage(batch: str,revision: int,key: str):
    with warehouse() as pg:
        rows=pg.execute("""select i.result,i.tx::text,i.settlement::text,i.book::text,p.rules,
            s.src,s.checksum from items i join publications p using(batch,rev)
            join sources s using(batch,rev) where batch=%s and rev=%s and id=%s order by src""",
            (batch,revision,key)).fetchall()
        return {'columns':['result','transaction','settlement','ledger','rules','source','sha256'],'rows':rows}


@app.get('/assistant/{batch}/{key}')
def assistant(batch: str,key: str):
    """A local Ollama model can prioritize one retrieved explanation only."""
    result=investigate(batch,key)
    lines=result['evidence'].splitlines()
    model=os.getenv('OLLAMA_MODEL')
    if not model or result['evidence']=='Insufficient evidence':
        return result
    try:
        res=httpx.post('http://127.0.0.1:11434/api/generate',json=dict(model=model,
            prompt='Choose the most specific rule to investigate. Return only its zero-based index. '+str(list(enumerate(lines))),
            stream=False),timeout=15)
        res.raise_for_status()
        idx=int(res.json()['response'])
        if 0<=idx<len(lines):
            result['model_priority']=lines[idx]
    except (httpx.HTTPError,KeyError,ValueError,TypeError):
        result['model_priority']='Unavailable'
    return result
