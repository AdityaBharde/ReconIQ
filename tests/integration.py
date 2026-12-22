"""Run after publishing fixture100000, with PostgreSQL online."""
import unittest
from fastapi.testclient import TestClient
from reconiq.web.api import app
from reconiq.security.access import principal
from unittest.mock import patch
from reconiq.storage.warehouse import warehouse,publish
from psycopg.errors import RaiseException


class Demo(unittest.TestCase):
    def test_api(self):
        with patch.dict(app.dependency_overrides, {principal: lambda: {'roles':['auditor']}}), TestClient(app) as client:
            self.assertEqual(client.get('/batches/fixture100000').json()['results']['OK'],99988)
            self.assertEqual(client.get('/assistant/fixture100000/13').json()['evidence'],'Insufficient evidence')
            self.assertIn('MISMATCH',client.get('/assistant/fixture100000/11').json()['evidence'])
            self.assertEqual(len(client.get('/reports/fixture100000/1/lineage/13').json()['rows']),3)
            self.assertEqual(client.get('/reports/fixture100000/2').status_code,404)
            self.assertEqual(sum(r[3] for r in client.get('/reports/fixture100000/1').json()['rows']),99988)

    def test_report_filter(self):
        with patch.dict(app.dependency_overrides, {principal: lambda: {'roles':['auditor']}}), TestClient(app) as client:
            rows=client.get('/reports/fixture100000/1?day=2026-01-14&currency=INR').json()['rows']
            self.assertEqual(len(rows),1)
            self.assertEqual(rows[0][:3],['2026-01-14','CARD','INR'])

    def test_warehouse(self):
        self.assertEqual(publish('fixture100000',1),'Already published')
        with self.assertRaises(RaiseException), warehouse() as pg:
            pg.execute('update summary set balance=balance where false')
        self.assertRaises(ValueError,publish,'fixture1000000',1)


if __name__=='__main__':
    unittest.main()
