import unittest

from lakehouse.anomalies import baseline_alerts, evaluate_predictions, review_priorities


class AnomalyChecks(unittest.TestCase):
    def test_flat_baseline_and_cold_start(self):
        self.assertEqual(baseline_alerts(1000, 5, [], []), {})
        alerts = baseline_alerts(1000, 5, [100] * 7, [5] * 7)
        self.assertTrue(alerts["volume_spike"]["alert"])
        self.assertFalse(alerts["settlement_delay"]["alert"])

    def test_currency_separates_recurrence(self):
        row = {"transaction_id": "payment", "merchant_id": "shop", "currency": "INR",
               "rule": "MISSING_SETTLEMENT", "exposure": 700}
        self.assertEqual(review_priorities([row], [dict(row, currency="USD")] * 5), [])
        self.assertEqual(review_priorities([row], [row] * 3)[0]["reasons"],
                         ["Rule recurred for this merchant and currency"])

    def test_metrics_use_labels(self):
        result = evaluate_predictions([True, True, False, False], [True, False, True, False])
        self.assertEqual(result, {"accuracy": .5, "false_positive_rate": .5, "recall": .5})
