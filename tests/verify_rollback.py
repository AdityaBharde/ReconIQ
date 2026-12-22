"""PostgreSQL publication must roll back if an approved aggregate or its input changes."""
import unittest
import tempfile
import os
import uuid
from pathlib import Path
from reconiq.pipeline import recon
from reconiq.storage.warehouse import warehouse,publish
from reconiq.data.generate import generate
from unittest.mock import patch


class Integrity(unittest.TestCase):
    def test_source_corruption(self):
        db_password=os.getenv("WAREHOUSE_PASSWORD")
        if not db_password:
            db_password=next(line.split('=',1)[1] for line in Path('.env').read_text().splitlines()
                             if line.startswith('WAREHOUSE_PASSWORD='))
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(os.chdir,os.getcwd())
        os.chdir(folder.name)
        batch=uuid.uuid4().hex
        generate('input',16)
        with recon.connect() as db:
            recon.run(db,batch,'input','tester',engine='reference')
            recon.transition(db,batch,1,'test-checker',1)
            recon.transition(db,batch,1,'test-checker',2)
            db.execute("update standardized set money=money+0.01 where id='13' and src='ledger'")
        with patch.dict(os.environ,WAREHOUSE_PASSWORD=db_password):
            # Commit the schema first so rollback leaves an empty table on fresh CI databases.
            with warehouse() as pg:
                pg.execute((recon.ROOT / "warehouse.sql").read_text(encoding="utf-8-sig"))
            self.assertRaisesRegex(ValueError,'Warehouse aggregate mismatch',publish,batch,1)
            with warehouse() as pg:
                self.assertEqual(pg.execute("select count(*) from publications where batch=%s",(batch,)).fetchone()[0],0)


if __name__=='__main__':
    unittest.main()
