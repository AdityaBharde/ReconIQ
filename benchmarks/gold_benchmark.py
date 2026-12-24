"""Measure Gold reconciliation over deterministic in-memory Silver inputs."""
import argparse
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import platform
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from bronze.main import session
from gold.main import decide


def inputs(spark, count, partitions):
    ids = spark.range(count, numPartitions=partitions)
    instant = F.lit("2026-01-01T00:00:00Z").cast("timestamp")
    common = [
        F.col("id").cast("string").alias("transaction_id"),
        F.lit("INR").alias("currency"),
        instant.alias("created_at"),
        instant.alias("event_at"),
    ]

    def rows(source, condition, amount, **attributes):
        return ids.where(condition).select(
            *common, F.concat(F.lit(source), F.col("id")).alias("source_id"),
            F.concat(F.lit(source), F.col("id")).alias("event_id"),
            amount.cast("decimal(20,2)").alias("amount"),
            *(F.lit(value).alias(key) for key, value in attributes.items()),
        )

    missing_bank = F.col("id") % 100 == 0
    wrong_bank = F.col("id") % 100 == 1
    payments = rows("P", F.lit(True), F.lit(100), merchant_id="M1", payment_method="UPI", status="SUCCESS")
    bank = rows("S", ~missing_bank, F.when(wrong_bank, 99).otherwise(100), posting_type="SETTLEMENT", copy_number=1)
    ledger = rows("L", F.lit(True), F.lit(100), posting_type="CREDIT")
    return payments, bank, ledger


def measure(spark, count, partitions, hourly_usd):
    start = time.perf_counter()
    rows = decide(*inputs(spark, count, partitions), datetime(2026, 1, 3, tzinfo=timezone.utc), {})
    by_rule = rows.groupBy("rule").agg(F.count("*").alias("transactions"), F.sum("exposure").alias("exposure")).collect()
    elapsed = time.perf_counter() - start
    totals = {row.rule: row.transactions for row in by_rule}
    if sum(totals.values()) != count or totals != {
            "POSTINGS_MATCH": count * 98 // 100, "MISSING_SETTLEMENT": count // 100,
            "BANK_AMOUNT_MISMATCH": count // 100}:
        raise RuntimeError(f"Unexpected reconciliation distribution {totals}")
    price = float(hourly_usd) if hourly_usd is not None else None
    return {
        "scope": "Gold decision rules over synthetic Spark range inputs; excludes ingestion and Delta writes",
        "transactions": count,
        "outcomes": totals,
        "exposure_inr": str(sum(row.exposure for row in by_rule)),
        "wall_seconds": round(elapsed, 3),
        "transactions_per_second": round(count / elapsed, 1),
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "platform": platform.platform(),
        "input_partitions": partitions,
        "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
        "entered_compute_usd_per_hour": price,
        "estimated_compute_usd_per_million": round(price * (elapsed / 3600) * (1_000_000 / count), 6)
        if price is not None else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("transactions", type=int, choices=[100_000, 1_000_000, 10_000_000])
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--hourly-usd", type=Decimal, help="Measured or published all-worker compute price")
    args = parser.parse_args()
    if args.partitions <= 0 or (args.hourly_usd is not None and
                                (not args.hourly_usd.is_finite() or args.hourly_usd < 0)):
        parser.error("Use positive partition count and a finite nonnegative rate")
    spark = session()
    try:
        spark.conf.set("spark.sql.shuffle.partitions", args.partitions)
        print(json.dumps(measure(spark, args.transactions, args.partitions, args.hourly_usd)), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
