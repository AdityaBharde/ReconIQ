import json
import unittest
from datetime import datetime, timezone
from decimal import Decimal

from silver.events import Rules, decode


def payload(op="c", amount="123.10", lsn=1, **changes):
    row = dict(transaction_id="TXN123", amount=amount, payment_method="upi",
               merchant_id="m01", status="success", created_at="2025-03-01T09:00:00+05:30")
    row.update(changes)
    return json.dumps(dict(op=op, after=row if op != "d" else None, before=row if op == "d" else None,
                           source=dict(table="payments", db="payments", lsn=lsn),
                           ts_ms=1740800000000)).encode()


class SilverDecoderTests(unittest.TestCase):
    def test_standardization_and_stable_delivery_identity(self):
        record = decode("reconiq.payments", b"TXN123", payload(), Rules())
        self.assertEqual(record["amount"], Decimal("123.10"))
        self.assertEqual(record["created_at"], datetime(2025, 3, 1, 3, 30, tzinfo=timezone.utc))
        self.assertEqual((record["currency"], record["status"], record["payment_method"]),
                         ("INR", "SUCCESS", "UPI"))
        self.assertEqual(record["event_id"], decode("reconiq.payments", None, payload(), Rules())["event_id"])

    def test_quarantine_reasons(self):
        for raw, reason in ((payload(amount="123.101"), "fractional_paise_amount"),
                            (payload(currency="bogus"), "unsupported_currency"),
                            (payload(created_at="2025-03-01 14:30"), "invalid_created_at")):
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                decode("reconiq.payments", None, raw, Rules())

    def test_delete_and_tombstone_are_distinct(self):
        deleted = decode("reconiq.payments", None, payload("d"), Rules())
        self.assertTrue(deleted["is_deleted"])
        self.assertEqual(decode("reconiq.payments", None, None, Rules())["outcome"], "tombstone")

    def test_versioned_additive_contract(self):
        envelope = json.loads(payload())
        envelope["schema_version"] = 2
        envelope["after"].update(currency="INR", fee="1.20")
        raw = json.dumps(envelope).encode()
        with self.assertRaisesRegex(ValueError, "unsupported_schema_version"):
            decode("reconiq.payments", None, raw, Rules())
        self.assertEqual(decode("reconiq.payments", None, raw, Rules(schema_versions=(1, 2)))["fee"],
                         Decimal("1.20"))
