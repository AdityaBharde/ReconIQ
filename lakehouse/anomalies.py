"""Explainable review priorities from completed Gold decisions."""
from collections import Counter
from statistics import median
import math

def robust_score(value, history, minimum_scale=1):
    """Use only prior observations and tolerate flat baselines."""
    if len(history) < 7:
        return None
    center = median(history)
    scale = max(minimum_scale, 1.4826 * median(abs(item - center) for item in history))
    return max(0.0, (value - center) / scale)

def review_priorities(current, historical, *, exposure_threshold=10000, recurrence_threshold=3):
    """Report suggestions only. Monetary values are expressed in the decision currency."""
    counts = Counter((r["merchant_id"], r["currency"], r["rule"]) for r in historical)
    results = []
    for row in current:
        exposure = float(row["exposure"])
        recurrence = counts[row["merchant_id"], row["currency"], row["rule"]]
        reasons = []
        if exposure >= exposure_threshold:
            reasons.append("Exposure meets escalation threshold")
        if recurrence >= recurrence_threshold:
            reasons.append("Rule recurred for this merchant and currency")
        if exposure > 0 and reasons:
            score = round(math.log1p(exposure / exposure_threshold) + math.log1p(recurrence), 3)
            results.append({"transaction_id": row["transaction_id"], "currency": row["currency"],
                            "score": score, "reasons": reasons})
    return sorted(results, key=lambda result: (-result["score"], result["transaction_id"]))

def baseline_alerts(volume, delay_seconds, previous_volumes, previous_delays, threshold=4):
    checks = {
        "volume_spike": robust_score(volume, previous_volumes),
        "settlement_delay": robust_score(delay_seconds, previous_delays),
    }
    return {kind: {"score": value, "alert": value >= threshold}
            for kind, value in checks.items() if value is not None}

def evaluate_predictions(labels, predicted):
    if len(labels) != len(predicted) or not labels:
        raise ValueError("Use equal, nonempty held-out labels and predictions")
    tp = sum(a and p for a, p in zip(labels, predicted))
    fp = sum(not a and p for a, p in zip(labels, predicted))
    positives = sum(labels)
    negatives = len(labels) - positives
    return {"accuracy": (tp + negatives - fp) / len(labels),
            "false_positive_rate": fp / negatives if negatives else None,
            "recall": tp / positives if positives else None}

def compare_isolation_forest(train, test, labels, rule_predictions):
    """Train on prior observations only. Each sample holds volume and settlement delay."""
    from sklearn.ensemble import IsolationForest
    detector = IsolationForest(random_state=42, contamination="auto")
    detector.fit(train)
    return {"rules": evaluate_predictions(labels, rule_predictions),
            "isolation_forest": evaluate_predictions(labels, [x == -1 for x in detector.predict(test)])}
