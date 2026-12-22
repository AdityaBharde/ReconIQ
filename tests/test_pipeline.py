import csv
import os
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from reconiq.pipeline import recon as r
from reconiq.data.generate import generate


def run_case(*args,**kwargs):
    return r.run(*args,engine=os.getenv('TEST_ENGINE','reference'),**kwargs)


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
        return run_case(self.db,'test','input','maker')

    def test_incremental_batches(self):
        self.load()
        original = self.q("select * from totals where batch='test' order by day").fetchall()
        generate('next', 17)
        for path in Path('next').glob('*.csv'):
            lines = path.read_text().splitlines()
            path.write_text(lines[0]+'\n'+lines[-1]+'\n')
        run_case(self.db, 'next', 'next', 'maker')
        self.assertEqual(run_case(self.db,'next','next','maker'), 'Already processed')
        self.assertEqual(original, self.q("select * from totals where batch='test' order by day").fetchall())
        self.assertEqual(self.q("select count(*),sum(tx) from reconciliation where batch='next'").fetchone(),
                         (1, Decimal('1.17')))
        self.assertEqual(self.q("select count(*) from reports").fetchone()[0],2)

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
            run_case(self.db,'test','input','maker',interrupt=True)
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
        folder='work/raw/test'
        if os.getenv('TEST_ENGINE')=='spark':
            folder='parquet'
            Path(folder).mkdir()
            for src in r.SOURCES:
                self.q(f"copy (from read_parquet('work/layers/test/raw/{src}/part-*.parquet')) to 'parquet/{src}.parquet' (format parquet)")
        self.assertEqual(run_case(self.db,'second',folder,'maker')['results']['OK'],4)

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

    def test_missing_transaction(self):
        path=Path('input/transactions.csv')
        path.write_text(''.join(line for line in path.read_text().splitlines(True) if not line.startswith('13,')))
        self.assertEqual(self.load()['results']['MISSING_TRANSACTION'],1)

    def test_amount_ceiling(self):
        path=Path('input/ledger.csv')
        path.write_text(path.read_text().replace(',1.13',',10000000.01'))
        self.load()
        self.assertEqual(self.q("select rule from quarantine where id='13'").fetchone()[0],'LIMIT')

    def test_daily(self):
        from reconiq.data.simulate import simulate
        simulate('daily',100,20260101)
        run_case(self.db,'day1','daily','maker')
        self.assertEqual(self.q("select count(distinct d) from standardized").fetchone()[0],1)
        self.assertEqual(str(self.q("select min(d) from standardized").fetchone()[0]),'2026-01-01')
