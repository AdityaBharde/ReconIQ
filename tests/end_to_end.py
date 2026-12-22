"""Host-side integration checks for an isolated Spark demonstration batch."""
import csv
import os
import secrets
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch
from decimal import Decimal
from fastapi.testclient import TestClient
from reconiq.pipeline import recon
from reconiq.security import identity
from reconiq.storage import warehouse
from reconiq.web.api import app
from reconiq.security.access import principal
from unittest.mock import patch


def check(batch):
    if not (batch.startswith('daily') or batch.startswith('spark')):
        raise ValueError('Use a generated demo batch')
    with recon.connect() as db:
        status=recon.status(db,batch)
        assert status['engine']=='spark'
        assert sum(status['results'].values())==100000
        history=status['history']
        assert history[0][2] in ('airflow','demo-maker')
        assert len([a for a in history if a[1]==0])==1
        if len(history)==1:
            try:
                recon.export(db,batch,1)
            except ValueError:
                pass
            else:
                raise AssertionError('Draft leaked')
        with tempfile.TemporaryDirectory() as temp, patch.object(identity,'FILE',Path(temp)/'demo.json'):
            secret=secrets.token_hex(20)
            identity.provision([('test-checker','checker',secret)])
            with patch.dict(os.environ,RECON_SECRET=secret):
                for step,action in enumerate(('review','approve'),1):
                    if len(history)<=step:
                        identity.check_cli([action,batch,'1','test-checker'])
                        recon.transition(db,batch,1,'test-checker',step)
        expected=db.execute("""select currency,sum(records),sum(balance) from totals
                         where batch=? and rev=1 group by currency""",[batch]).fetchall()
        path=recon.export(db,batch,1)
        with path.open() as f:
            rows=list(csv.DictReader(f))
        for currency,n,balance in expected:
            assert sum(Decimal(row['balance']) for row in rows if row['currency']==currency)==balance
        with path.with_name(path.stem+'-exceptions.csv').open() as f:
            detail=list(csv.DictReader(f))
        assert sum(int(r['count']) for r in detail if r['scope']=='payments')==100000
        key=db.execute("select id from reconciliation where batch=? and result='MISMATCH' limit 1",[batch]).fetchone()[0]
    warehouse.publish(batch,1)
    assert warehouse.publish(batch,1)=='Already published'
    with warehouse.warehouse() as pg:
        total=pg.execute('select count(*) from fact_payment where batch=%s and rev=1',(batch,)).fetchone()[0]
        assert total==sum(row[1]-row[2] for row in status['source_total_rejected'])
        assert pg.execute('select count(*) from events where batch=%s and rev=1',(batch,)).fetchone()[0]==3
    with patch.dict(app.dependency_overrides, {principal: lambda: {'roles':['auditor']}}), TestClient(app) as client:
        report=f'/reports/{batch}/1'
        summary=client.get(report+'/aggregate?period=year&by_category=false').json()
        for currency,n,balance in expected:
            match=[row for row in summary if row[2]==currency]
            assert sum(row[3] for row in match)==n
            assert sum(Decimal(row[4]) for row in match)==balance
        assert client.get(report+'/aggregate?period=unknown').status_code==422
        assert len(client.get(report+'/lineage/'+key).json()['rows'])==3
        assert 'MISMATCH' in client.get(f'/batches/{batch}/exceptions/{key}').json()['evidence']
        assert ['payments','MISMATCH',status['results']['MISMATCH']] in client.get(report+'/exceptions').json()
        assert client.get(f'/reports/{batch}/2').status_code==404
    print('Verified Spark draft, review, approval, CSV, PostgreSQL facts, lineage and API',batch,expected)


if __name__=='__main__':
    check(sys.argv[1])
