import os
import time
import unittest
from unittest.mock import patch
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from reconiq.web.api import app
from streamlit.testing.v1 import AppTest


class Web(unittest.TestCase):
    def test_roles(self):
        private=rsa.generate_private_key(public_exponent=65537,key_size=2048)
        now=int(time.time())
        def token(role,**changes):
            claims=dict(iss='https://issuer',aud='reports',sub='tester',roles=[role],iat=now,exp=now+120)
            claims.update(changes)
            return {'Authorization':'Bearer '+jwt.encode(claims,private,algorithm='RS256')}
        with patch.dict(os.environ,OIDC_ISSUER='https://issuer',OIDC_AUDIENCE='reports',
                        OIDC_JWKS_URL='https://issuer/keys'), patch('reconiq.security.access.keys') as keys, TestClient(app) as client:
            keys.return_value.get_signing_key_from_jwt.return_value.key=private.public_key()
            def status(path,headers=None):
                return client.get(path,headers=headers).status_code
            self.assertEqual(status('/batches/x'),401)
            self.assertEqual(status('/batches/x',token('viewer',exp=now-1)),401)
            self.assertEqual(status('/batches/x',token('viewer',aud='other')),401)
            self.assertEqual(status('/batches/x',token('unknown')),403)
            self.assertEqual(status('/assistant/x/1',token('viewer')),403)
            self.assertEqual(status('/reports/x/1/lineage/1',token('analyst')),403)
            with patch('reconiq.web.api.status',return_value={'engine':'spark'}),patch('reconiq.web.api.duckdb.connect'):
                self.assertEqual(status('/batches/x',token('viewer')),200)
            with patch('reconiq.web.api.investigate',return_value={'evidence':'Insufficient evidence'}):
                self.assertEqual(status('/assistant/x/1',token('analyst')),200)
            with patch('reconiq.web.api.warehouse'):
                self.assertEqual(status('/reports/x/1/lineage/1',token('auditor')),200)

    def test_dashboard(self):
        with patch.dict(os.environ,RECON_DASHBOARD_DEMO='1'):
            page=AppTest.from_file('../reconiq/web/dashboard.py').run(timeout=40)
            self.assertFalse(page.exception)
            self.assertEqual(page.metric[2].value,'2,978')
            page.selectbox[1].select('USD').run()
            self.assertFalse(page.exception)
            page.selectbox[0].select(('spark100000',1)).run()
            self.assertEqual(page.metric[1].value,'99,988')

    def test_live_warehouse(self):
        with patch.dict(os.environ,RECON_DASHBOARD_DEMO='0'),patch('streamlit.user') as user:
            user.is_logged_in=True
            user.to_dict.return_value={'roles':['auditor'],'exp':time.time()+600}
            page=AppTest.from_file('../reconiq/web/dashboard.py').run(timeout=30)
            self.assertFalse(page.exception)
            self.assertTrue(any(h.value=='Approval history' for h in page.subheader))
            user.to_dict.return_value={'roles':['unknown'],'exp':time.time()+600}
            page.run()
            self.assertTrue(page.error)
            self.assertFalse(page.metric)

    def test_alert_receiver(self):
        from reconiq.alerts import notify
        with patch.dict(os.environ,RECON_FAILURE_WEBHOOK='https://receiver.invalid/events'),patch('reconiq.alerts.urlopen') as send:
            send.return_value.__enter__.return_value.status=204
            self.assertTrue(notify('day1','spark_etl'))
            self.assertIn(b'spark_etl',send.call_args.args[0].data)
            send.side_effect=TimeoutError()
            self.assertFalse(notify('day1','spark_etl'))
