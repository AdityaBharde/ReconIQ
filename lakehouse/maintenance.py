"""Compact Delta files and vacuum with Delta's retention safety checks enabled."""
from datetime import timedelta
import sys

sys.path.insert(0, "/opt/bronze")
from main import NAME, ROOT, session

spark = session()
try:
    cls = spark._jvm.io.delta.tables.DeltaTable
    paths = [f"{ROOT}/silver/{NAME}/{name}" for name in ("payments", "settlements", "ledger")]
    paths.extend(f"{ROOT}/gold/{NAME}/{name}" for name in
                 ("reconciled_transactions", "pending_transactions", "exceptions",
                  "financial_exposure", "daily_metrics", "reconciliation_history"))
    for path in paths:
        if cls.isDeltaTable(spark._jsparkSession, path):
            table = cls.forPath(spark._jsparkSession, path)
            table.optimize().executeCompaction()
            table.vacuum(timedelta(days=7).total_seconds() / 3600)
finally:
    spark.stop()
