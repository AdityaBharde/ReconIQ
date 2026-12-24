"""Single-writer Kafka to Delta ingestion and an independent bounded audit."""
import json
import os
import sys
import time

from pathlib import Path

from pyspark.sql import SparkSession, functions as F

BROKERS = "kafka:9092"
TOPICS = os.getenv("BRONZE_TOPICS", "reconiq.payments,reconiq.settlements,reconiq.ledger")
BUCKET = os.getenv("BRONZE_BUCKET", "")
ROOT = "s3a://" + BUCKET if BUCKET else "file:///lake"
NAME = os.getenv("BRONZE_DATASET", "events")
if not NAME.replace("-", "").isalnum():
    raise ValueError("Invalid dataset name")
TABLE = f"{ROOT}/bronze/{NAME}"
CHECKPOINT = f"{ROOT}/checkpoints/{NAME}"
RAW = ["topic", "partition", "offset", "timestamp", "timestampType", "key", "value", "headers"]


def session():
    builder = (SparkSession.builder.appName("ReconIQ-Bronze")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false"))
    if BUCKET:
        region = os.environ["BRONZE_REGION"]
        builder = (builder.config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
                   .config("spark.hadoop.fs.s3a.bucket.probe", "0")
                   .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                           "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def kafka(reader):
    return (reader.format("kafka").option("kafka.bootstrap.servers", BROKERS)
            .option("subscribe", TOPICS).option("includeHeaders", "true")
            .option("startingOffsets", "earliest").option("failOnDataLoss", "true"))


def stream(spark):
    events = kafka(spark.readStream).option("maxOffsetsPerTrigger", 50000).load()
    raw = (events.select(*RAW).withColumn("ingested_at", F.current_timestamp())
           .withColumn("ingestion_date", F.to_date("ingested_at"))
           .observe("delay", F.avg((F.col("ingested_at").cast("double") -
                                   F.col("timestamp").cast("double")) * 1000).alias("mean_ms")))
    query = (raw.writeStream.format("delta").outputMode("append")
             .partitionBy("ingestion_date").option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=os.getenv("BRONZE_TRIGGER", "30 seconds"))
             .start(TABLE))
    last = None
    while not query.awaitTermination(2):
        p = query.lastProgress
        if not p or p["timestamp"] == last:
            continue
        last = p["timestamp"]
        source = p["sources"][0]
        progress = dict(batch=p["batchId"], rows=p["numInputRows"],
                              rows_per_second=p["processedRowsPerSecond"],
                              processing_ms=p["durationMs"].get("triggerExecution"),
                              latency=p.get("observedMetrics"), kafka=source.get("metrics"),
                              end_offsets=source.get("endOffset"))
        metrics = source.get("metrics") or {}
        try:
            progress["lag_offsets"] = int(metrics["maxOffsetsBehindLatest"])
        except (KeyError, TypeError, ValueError):
            pass
        print(json.dumps(progress), flush=True)
        path = os.getenv("BRONZE_PROGRESS_FILE")
        if path:
            target = Path(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            progress["last_batch_timestamp"] = time.time()
            temp = target.with_suffix(".tmp")
            temp.write_text(json.dumps(progress), encoding="utf-8")
            temp.replace(target)


def audit(spark, expected):
    # Freeze a Kafka range before reading Delta so ongoing appends cannot skew the comparison.
    source = kafka(spark.read).option("endingOffsets", "latest").load().select(*RAW).persist()
    count = source.count()
    if not count or (expected and count != expected):
        raise RuntimeError(f"Unexpected Kafka count {count}, expected {expected or 'nonzero'}")
    bounds = source.groupBy("topic", "partition").agg(F.min("offset").alias("lo"),
                                                       F.max("offset").alias("hi"))
    deadline = time.monotonic() + int(os.getenv("AUDIT_TIMEOUT", "240"))
    delta = spark._jvm.io.delta.tables.DeltaTable
    while not delta.isDeltaTable(spark._jsparkSession, TABLE):
        if time.monotonic() >= deadline:
            raise TimeoutError("Delta table did not appear")
        time.sleep(5)
    while True:
        target = (spark.read.format("delta").load(TABLE)
                  .join(F.broadcast(bounds), ["topic", "partition"])
                  .filter("offset between lo and hi").select(*RAW))
        actual = target.count()
        if actual >= count or time.monotonic() >= deadline:
            break
        time.sleep(5)
    missing = source.exceptAll(target).count()
    extra = target.exceptAll(source).count()
    print(json.dumps(dict(kafka=count, delta=actual, missing=missing, extra=extra)), flush=True)
    if extra or missing:
        raise RuntimeError("Kafka and Delta differ within retained offset ranges")


if __name__ == "__main__":
    spark = session()
    try:
        if sys.argv[1:2] == ["audit"]:
            audit(spark, int(sys.argv[2]) if len(sys.argv) > 2 else None)
        else:
            stream(spark)
    finally:
        spark.stop()
