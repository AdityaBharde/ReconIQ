"""Run via spark-submit inside the Bronze image with PYTHONPATH=/repo."""

from datetime import datetime
from tempfile import TemporaryDirectory


from bronze.main import session
from silver.main import process
from tests.silver_checks import payload

columns = "topic string, partition int, offset long, timestamp timestamp, ingested_at timestamp, key binary, value binary"


def run(spark, root):
    def append(*events):
        now = datetime.now()
        rows = [("reconiq.payments", 0, offset, now, now, b"TXN123", value) for offset, value in events]
        spark.createDataFrame(rows, columns).write.format("delta").mode("append").save(root + "/bronze")

    def process_once():
        process(spark, root + "/bronze", root + "/silver", root + "/checkpoint",
                root + "/quarantine", root + "/metrics")

    def read(path):
        return spark.read.format("delta").load(root + path)

    append((1, payload("r", lsn=100)), (2, payload("u", "150", lsn=103)), (3, b"not JSON"))
    process_once()
    assert read("/silver/payments").first().amount == 150
    append((4, payload("u", "140", lsn=102)), (5, payload("d", "150", lsn=104)),
           (6, payload("u", "150", lsn=103)), (7, None))
    process_once()
    record = read("/silver/payments").first()
    assert record.amount == 150 and record.source_lsn == 104 and record.is_deleted
    process_once()
    assert read("/quarantine").count() == 1
    assert read("/metrics").count() == 7
    print("Silver incremental Delta test passed")


if __name__ == "__main__":
    with TemporaryDirectory() as root, session() as spark:
        run(spark, root)
