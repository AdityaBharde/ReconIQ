"""Read-only local investigation API. No approval or balance mutation routes."""
import os
from datetime import date
import httpx
import duckdb
from fastapi import FastAPI, HTTPException, Depends
from reconiq.security.access import principal, investigate_access, audit_access
from reconiq.pipeline.recon import explain, status
from reconiq.storage.warehouse import warehouse

app = FastAPI(title='ReconIQ',version='1.0', dependencies=[Depends(principal)])


@app.get('/batches/{batch}')
def metrics(batch: str):
    with duckdb.connect('work/recon.db',read_only=True) as db:
        return status(db,batch) or {'state':'unknown'}


@app.get('/batches/{batch}/exceptions/{key}', dependencies=[Depends(investigate_access)])
def investigate(batch: str,key: str):
    with duckdb.connect('work/recon.db',read_only=True) as db:
        evidence=explain(db,batch,key)
        if evidence=='Insufficient evidence':
            return {'evidence':evidence}
        rows=db.execute("""select src,day,account,category,currency,amount,rule
            from standardized where batch=? and id=? order by src limit 20""",[batch,key]).fetchall()
        meta=db.execute('select src,filename,checksum from files where batch=? order by src',[batch]).fetchall()
    return {'sources':meta,'evidence':evidence,'fields':['source','day','account','category','currency','amount','rule'],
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


@app.get('/reports/{batch}/{revision}/lineage/{key}', dependencies=[Depends(audit_access)])
def lineage(batch: str,revision: int,key: str):
    with warehouse() as pg:
        rows=pg.execute("""select i.result,i.tx::text,i.settlement::text,i.book::text,p.rules,
            s.src,s.checksum from items i join publications p using(batch,rev)
            join sources s using(batch,rev) where batch=%s and rev=%s and id=%s order by src""",
            (batch,revision,key)).fetchall()
        return {'columns':['result','transaction','settlement','ledger','rules','source','sha256'],'rows':rows}


@app.get('/assistant/{batch}/{key}', dependencies=[Depends(investigate_access)])
def assistant(batch: str,key: str):
    """A local Ollama model can prioritize one retrieved explanation only."""
    result=investigate(batch,key)
    lines=result['evidence'].splitlines()
    # Prefer the underlying validation failure over the generic INVALID group marker.
    specific=[line for line in lines if ' reconciliation v1 INVALID:' not in line]
    lines=specific or lines
    model=os.getenv('OLLAMA_MODEL')
    if not model or result['evidence']=='Insufficient evidence':
        return result
    try:
        res=httpx.post('http://127.0.0.1:11434/api/generate',json=dict(model=model,
            prompt='Prioritize the most specific recorded failure. Select its zero-based index. '+str(list(enumerate(lines))),
            format={'type':'object','properties':{'index':{'type':'integer','enum':list(range(len(lines)))}},
                    'required':['index']},options={'temperature':0,'num_predict':32},keep_alive='2m',
            stream=False),timeout=90)
        res.raise_for_status()
        idx=__import__('json').loads(res.json()['response'])['index']
        if type(idx) is int and 0<=idx<len(lines):
            result['model_priority']=lines[idx]
    except (httpx.HTTPError,KeyError,ValueError,TypeError):
        result['model_priority']='Unavailable'
    return result

@app.get('/reports/{batch}/{revision}/exceptions')
def exceptions(batch: str,revision: int):
    with warehouse() as pg:
        return pg.execute("""select scope,classification,records from exception_summary
            where batch=%s and rev=%s order by scope,classification""",(batch,revision)).fetchall()


@app.get('/reports/{batch}/{revision}/aggregate')
def aggregate(batch: str,revision: int,period: str='day',by_category: bool=True):
    periods={'day':'day','month':"date_trunc('month',day)::date",'year':"date_trunc('year',day)::date"}
    if period not in periods:
        raise HTTPException(422,'Expected day, month or year')
    category='category' if by_category else "'ALL'::text"
    with warehouse() as pg:
        return pg.execute(f"""select {periods[period]},{category},currency,sum(records)::bigint,sum(balance)::text
                    from summary where batch=%s and rev=%s group by 1,2,3 order by 1,2,3""",
                    (batch,revision)).fetchall()
