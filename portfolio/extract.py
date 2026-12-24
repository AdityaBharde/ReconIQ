"""Read only the isolated demo Delta table after an exact Kafka audit."""
import json
import os
import sys
sys.path[:0] = ["/report", "/opt/bronze", "/opt/reconiq"]
from main import BUCKET, NAME, ROOT, TABLE, audit, session

spark = session()
try:
    audit(spark, None)
    rows = spark.read.format("delta").load(TABLE).selectExpr(
        "topic", "CAST(value AS STRING) AS payload",
        "unix_millis(ingested_at) - unix_millis(timestamp) AS latency",
        "partition", "offset", "unix_millis(timestamp)", "unix_millis(ingested_at)")
    from reconcile import reconcile
    report = reconcile(rows.toLocalIterator(), list(map(int, sys.argv[1:])))
    report["storage"] = "Amazon S3" if BUCKET else "Local volume"
    if os.getenv("PORTFOLIO_GOLD") == "true":
        from lakehouse.report import export_gold
        report["gold"] = export_gold(spark, TABLE, ROOT, NAME)
    print("REPORT " + json.dumps(report, default=str))
finally:
    spark.stop()
