import unittest
from portfolio.run import settings


class LakeSettings(unittest.TestCase):
    def setUp(self):
        self.env = dict(PORTFOLIO_ROLE="arn:aws:iam::123456789012:role/reconiq-bronze-ap-south-1",
                        GITHUB_RUN_ID="12", GITHUB_RUN_ATTEMPT="1",
                        AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_SESSION_TOKEN="test")

    def test_local_ignores_inherited_credentials(self):
        self.env.pop("PORTFOLIO_ROLE")
        config = settings(self.env)
        self.assertFalse(config["BRONZE_BUCKET"])
        self.assertFalse(config["BRONZE_SESSION_TOKEN"])

    def test_new_broker_new_checkpoint(self):
        first = settings(self.env)
        self.assertEqual(first["BRONZE_BUCKET"], "reconiq-123456789012-ap-south-1")
        self.env["GITHUB_RUN_ATTEMPT"] = "2"
        self.assertNotEqual(first["BRONZE_DATASET"], settings(self.env)["BRONZE_DATASET"])

    def test_no_silent_fallback(self):
        self.env.pop("AWS_SESSION_TOKEN")
        with self.assertRaises(ValueError):
            settings(self.env)
        self.env["PORTFOLIO_ROLE"] = "wrong-role"
        with self.assertRaises(ValueError):
            settings(self.env)
