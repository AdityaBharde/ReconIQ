import os
import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch
from reconiq.security import identity
from reconiq.pipeline import recon
import json


class Access(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir,os.getcwd())
        os.chdir(tmp.name)
        identity.provision([('alice','maker','test-maker-secret'),('bob','checker','test-checker-secret')])

    def test_roles(self):
        with patch.dict(os.environ,RECON_SECRET='test-maker-secret'):
            identity.check_cli(['run','new','folder','alice'])
            self.assertRaises(PermissionError,identity.check_cli,['approve','new','1','alice'])
            self.assertRaises(PermissionError,identity.check_cli,['approve','new','1','bob'])
        with patch.dict(os.environ,RECON_SECRET='test-checker-secret'):
            identity.check_cli(['approve','new','1','bob'])
            self.assertRaises(PermissionError,identity.check_cli,['run','new','folder','bob'])
        self.assertRaises(ValueError,identity.check_cli,['run','new','folder','alice','extra'])

    def test_alert(self):
        with recon.connect() as db:
            self.assertRaises(ValueError,recon.run,db,'absent','missing','alice')
        event=json.loads(Path('work/alerts.jsonl').read_text())
        self.assertEqual((event['batch'],event['severity']),('absent','ERROR'))
