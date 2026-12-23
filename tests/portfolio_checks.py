import json
import unittest

from portfolio.reconcile import reconcile


def event(table, **values):
    row = dict(transaction_id="TXN01", amount="12.10", status="SUCCESS", payment_method="UPI")
    row.update(values)
    return "reconiq." + table, json.dumps({"op": "c", "after": row}), 50


class PortfolioTests(unittest.TestCase):
    def setUp(self):
        self.payment = event("payments")
        self.bank = event("settlements", settlement_id="B1")
        self.ledger = event("ledger", ledger_id="L1")

    def test_replay_vs_distinct_duplicate(self):
        rows = [self.payment, self.bank, self.ledger, self.bank]
        result = reconcile(rows, [1, 1, 1])
        self.assertEqual(result["replays"], 1)
        self.assertEqual(result["issues"]["Matched"], 1)
        rows.append(event("settlements", settlement_id="B2"))
        self.assertEqual(reconcile(rows, [1, 2, 1])["issues"]["Duplicate settlement"], 1)

    def test_missing_and_incorrect(self):
        self.assertEqual(reconcile([self.payment, self.bank], [1, 1, 0])["issues"]["Missing ledger"], 1)
        self.assertEqual(reconcile([self.payment, self.ledger], [1, 0, 1])["issues"]["Missing settlement"], 1)
        bank = event("settlements", settlement_id="B1", amount="12.11")
        self.assertEqual(reconcile([self.payment, bank, self.ledger], [1, 1, 1])["issues"]["Bank mismatch"], 1)

    def test_publish_gate(self):
        with self.assertRaises(ValueError):
            reconcile([self.payment], [2, 0, 0])
        with self.assertRaises(ValueError):
            reconcile([event("payments", status="FAILED"), self.bank], [1, 1, 0])
