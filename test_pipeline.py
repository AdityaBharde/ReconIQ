import csv
import os
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
import recon as r
from generate import generate


class Pipeline(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)
        generate('input', 16)
        self.db = r.connect()
        self.addCleanup(self.db.close)
        self.q = self.db.execute

    def load(self):
        return r.run(self.db,'test','input','maker')

    def test_rules(self):
        self.load()
        rows = self.q('select id,rule from quarantine order by cast(id as int)').fetchall()
        self.assertEqual(rows, list(zip('123456788', 'REQUIRED DATE FORMAT CURRENCY LIMIT ACCOUNT FORMAT DUPLICATE DUPLICATE'.split())) + [('12','DUPLICATE')]*2)

    def test_reconciliation(self):
        self.assertEqual(self.load()['results'],dict(INVALID=9, OK=4, MISSING_LEDGER=1, MISSING_SETTLEMENT=1, MISMATCH=1))
        self.assertEqual(self.q('select sum(balance),sum(records) from totals').fetchone(),(Decimal('4.58'),4))
        self.assertEqual(self.q("select balance from totals where day='2026-01-14'").fetchone()[0],Decimal('1.13'))

    def test_attribute_conflict(self):
        path = Path('input/ledger.csv')
        path.write_text(path.read_text().replace('13,A13,','13,A14,'))
        self.assertEqual(self.load()['results']['ATTRIBUTE_MISMATCH'],1)

    def test_retry(self):
        with self.assertRaises(RuntimeError):
            r.run(self.db,'test','input','maker',interrupt=True)
        self.assertEqual(r.status(self.db,'test')[0],'FAILED')
        self.assertEqual(self.q('select count(*) from reports').fetchone()[0],0)
        self.load()
        self.assertEqual(self.load(),'Already processed')
        self.assertEqual(self.q('select count(*) from reconciliation').fetchone()[0],16)
        self.assertEqual(self.q('select count(*) from reports').fetchone()[0],1)
        with open('input/ledger.csv','a') as f:
            f.write('\n')
        self.assertRaises(ValueError,self.load)

    def test_parquet(self):
        self.load()
        self.assertEqual(r.run(self.db,'second','work/raw/test','maker')['results']['OK'],4)

    def test_approval(self):
        self.load()
        self.assertRaises(ValueError,r.export,self.db,'test',1)
        self.assertRaises(ValueError,r.transition,self.db,'test',1,' MAKER ',1)
        self.assertRaises(ValueError,r.transition,self.db,'test',1,'checker',2)
        r.transition(self.db,'test',1,'checker',1)
        self.assertRaises(ValueError,r.export,self.db,'test',1)
        r.transition(self.db,'test',1,'checker',2)
        with r.export(self.db,'test',1).open() as f:
            self.assertEqual(len(list(csv.DictReader(f))),4)
        self.assertEqual(r.revise(self.db,'test','maker'),2)
        self.assertRaises(ValueError,r.export,self.db,'test',2)

    def test_explanation(self):
        self.load()
        self.assertIn('v1 DATE',r.explain(self.db,'test','2'))
        self.assertIn('MISMATCH',r.explain(self.db,'test','11'))
        self.assertEqual(r.explain(self.db,'test','900'),'Insufficient evidence')
