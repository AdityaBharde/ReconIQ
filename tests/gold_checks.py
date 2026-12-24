"""Run with the ReconIQ Spark/Delta container."""
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bronze.main import session
from gold.main import decide, run

D = Decimal
AT = datetime(2026, 1, 2, tzinfo=timezone.utc)
CREATED = datetime(2026, 1, 1, tzinfo=timezone.utc)
SCHEMA = """
    transaction_id string, source_id string, merchant_id string, payment_method string,
    currency string, amount decimal(20,2), created_at timestamp, event_at timestamp,
    status string, event_id string, posting_type string, copy_number int, is_deleted boolean
"""


def row(transaction, source, amount, status="SUCCESS", kind="PAYMENT", copy=None):
    return transaction, source, "M1", "UPI", "INR", D(amount), CREATED, CREATED, status, source, kind, copy, False


def main(spark):
    payment = spark.createDataFrame([
        row("P1", "P1", "100"), row("P2", "P2", "100"), row("P3", "P3", "100", "REFUNDED"),
        row("P4", "P4", "100"), row("P5", "P5", "100"), row("P6", "P6", "100"),
    ], SCHEMA)
    settlement = spark.createDataFrame([
        row("P1", "S11", "30"), row("P1", "S12", "68.50"), row("P3", "S3", "100"), row("P3", "S3R", "100", kind="REFUND"),
        row("P4", "S41", "100"), row("P4", "S42", "100", copy=2), row("P5", "S51", "30"),
        row("P6", "S61", "98"), row("P6", "S62", "98"),
    ], SCHEMA)
    ledger = spark.createDataFrame([
        row("P1", "L1", "100"), row("P3", "L3", "100"), row("P3", "L3R", "100", kind="REVERSAL"),
        row("P4", "L4", "100"), row("P5", "L5", "100"),
    ], SCHEMA)
    policy = {"sla_hours": 48, "fee": 2, "tolerance": "0.50"}
    decisions = {r.transaction_id: r for r in decide(payment, settlement, ledger, AT, policy).collect()}
    assert decisions["P1"].outcome == "matched"
    assert decisions["P2"].outcome == "pending"
    assert decisions["P3"].rule == "NET_ZERO_REVERSAL"
    assert decisions["P4"].rule == "DUPLICATE_SETTLEMENT"
    assert decisions["P5"].exposure == D("68")
    assert decisions["P6"].rule == "DUPLICATE_SETTLEMENT"
    # Keep Delta integration intentionally small. Subsequent exact postings resolve the first decision.
    with tempfile.TemporaryDirectory() as path:
        for table, frame in zip(("payments", "settlements", "ledger"), (payment, settlement, ledger)):
            frame.write.format("delta").save(path + "/silver/" + table)
        run(spark, path + "/silver", path + "/gold", AT, policy)
        spark.createDataFrame([row("P2", "S2", "98")], SCHEMA).write.format("delta").mode("append").save(
            path + "/silver/settlements")
        spark.createDataFrame([row("P2", "L2", "100")], SCHEMA).write.format("delta").mode("append").save(
            path + "/silver/ledger")
        run(spark, path + "/silver", path + "/gold", AT, policy)
        run(spark, path + "/silver", path + "/gold", AT, policy)
        base = path + "/gold/"
        history = spark.read.format("delta").load(base + "reconciliation_history")
        assert history.count() == 7
        assert history.filter("transaction_id='P2' AND resolved").count() == 1
        current = spark.read.format("delta").load(base + "reconciled_transactions")
        assert current.filter("transaction_id='P2' AND outcome='matched'").count() == 1
    print("Gold reconciliation passed")


if __name__ == "__main__":
    spark = session()
    try:
        main(spark)
    finally:
        spark.stop()
