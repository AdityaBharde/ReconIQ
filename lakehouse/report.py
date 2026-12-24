"""Publish approved fields from committed Gold tables into the portfolio artifact."""
from silver.main import aggregate, process
from gold.main import run

def export_gold(spark, bronze, root, dataset):
    silver = f"{root}/silver/{dataset}"
    gold = f"{root}/gold/{dataset}"
    quality = f"{silver}/quality"
    process(spark, bronze, silver, f"{root}/checkpoints/silver/{dataset}",
            f"{root}/quarantine/{dataset}", quality)
    run(spark, silver, gold)

    def read(path, *columns):
        return spark.read.format("delta").load(path).select(*columns)

    current = read(f"{gold}/reconciled_transactions", "transaction_id", "outcome", "rule",
                   "reason", "currency", "exposure", "merchant_id", "payment_method",
                   "payment_date", "resolved")
    decisions = []
    for row in current.toLocalIterator():
        decision = row.asDict()
        decision["transaction_id"] = row.transaction_id[:13]
        decisions.append(decision)
    daily = read(f"{gold}/daily_metrics", "payment_date", "currency", "transactions", "matched",
                 "exceptions", "pending", "exposure", "match_rate")
    return {
        "decisions": decisions,
        "daily": [r.asDict() for r in daily.toLocalIterator()],
        "quality": [r.asDict() for r in aggregate(spark.read.format("delta").load(quality)).collect()],
    }
