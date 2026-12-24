"""Incremental Bronze-to-Silver Delta projection with per-delivery audit lineage."""

import json

from pyspark.sql import Window, functions as F, types as T

from silver.events import KEYS, Rules, decode

STRING_FIELDS = (
    "table", "source_id", "transaction_id", "currency", "event_id", "operation",
    "payment_method", "status", "entry_type", "merchant_id", "merchant_name", "posting_type",
    "source_topic", "outcome", "reason",
)
SCHEMA = T.StructType(
    [T.StructField(name, T.StringType()) for name in STRING_FIELDS]
    + [T.StructField(name, T.TimestampType()) for name in ("event_at", "created_at", "kafka_at", "bronze_at")]
    + [T.StructField(name, T.DecimalType(20, 2)) for name in ("amount", "fee")]
    + [T.StructField(name, T.LongType()) for name in ("source_lsn", "source_offset")]
    + [T.StructField(name, T.IntegerType()) for name in ("source_partition", "copy_number", "schema_version")]
    + [T.StructField("is_deleted", T.BooleanType()), T.StructField("raw_value", T.BinaryType())]
)
DELIVERY = "t.source_topic = s.source_topic AND t.source_partition = s.source_partition AND t.source_offset = s.source_offset"
STATE_ORDER = "struct(s.source_lsn, s.operation <> 'r', s.source_offset) > struct(t.source_lsn, t.operation <> 'r', t.source_offset)"
STATE_COLUMNS = [name for name in SCHEMA.fieldNames() if name not in ("outcome", "reason", "raw_value")]


def parse_partition(rows, rules):
    for row in rows:
        lineage = dict(source_topic=row.topic, source_partition=row.partition, source_offset=row.offset,
                       kafka_at=row.timestamp, bronze_at=row.ingested_at)
        try:
            yield dict(lineage, **decode(row.topic, row.key, row.value, rules))
        except (json.JSONDecodeError, UnicodeDecodeError, RecursionError):
            yield dict(lineage, outcome="rejected", reason="malformed_payload", raw_value=row.value)
        except ValueError as error:
            yield dict(lineage, outcome="rejected", reason=str(error), raw_value=row.value)


def exists(spark, path):
    return spark._jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, path)


def prepare(spark, path, source):
    if not exists(spark, path):
        source.limit(0).write.format("delta").mode("errorifexists").save(path)


def merge(spark, path, source, key, update=False):
    if not exists(spark, path):
        source.write.format("delta").mode("errorifexists").save(path)
        return
    source.createOrReplaceTempView("reconiq_silver_merge_source")
    try:
        update_clause = ""
        if update:
            retain = {"amount", "fee", "created_at", "currency", "status", "entry_type",
                      "merchant_id", "merchant_name", "payment_method", "copy_number", "posting_type"}
            assignments = [
                f"t.{name} = coalesce(s.{name}, t.{name})" if name in retain else f"t.{name} = s.{name}"
                for name in STATE_COLUMNS
            ]
            # Full row updates must also respect explicitly removed optional values.
            update_clause = f"""
                WHEN MATCHED AND s.event_id <> t.event_id AND ({STATE_ORDER}) AND s.is_deleted
                    THEN UPDATE SET {", ".join(assignments)}
                WHEN MATCHED AND s.event_id <> t.event_id AND ({STATE_ORDER}) THEN UPDATE SET *
            """
        safe_path = path.replace("`", "``")
        spark.sql(f"""
            MERGE INTO delta.`{safe_path}` t USING reconiq_silver_merge_source s ON {key}
            {update_clause}
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView("reconiq_silver_merge_source")


def process(spark, bronze_path, silver_root, checkpoint, quarantine_path, metrics_path,
            rules=None, available_now=True):
    """Run a single writer over one stable Bronze table and Kafka offset namespace."""
    rules = rules or Rules()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    def microbatch(bronze, batch_id):
        kafka_order = Window.partitionBy("source_topic", "source_partition", "source_offset")
        parsed = spark.createDataFrame(bronze.rdd.mapPartitions(lambda rows: parse_partition(rows, rules)), SCHEMA)
        # A Bronze retry may contain the same Kafka position multiple times.
        records = (parsed.withColumn("delivery_copies", F.count("*").over(kafka_order))
                   .dropDuplicates(["source_topic", "source_partition", "source_offset"]).persist())
        try:
            audit = records.drop("raw_value")
            prepare(spark, metrics_path, audit)
            previous_ids = (spark.read.format("delta").load(metrics_path)
                            .where(F.col("outcome") == "accepted").select("event_id"))
            event_order = Window.partitionBy("event_id").orderBy("source_partition", "source_offset")
            ranked = (records.where(F.col("outcome") == "accepted").join(previous_ids, "event_id", "leftanti")
                      .withColumn("event_rank", F.row_number().over(event_order))
                      .where(F.col("event_rank") == 1).persist())
            try:
                state_order = Window.partitionBy("source_id").orderBy(
                    F.desc("source_lsn"), F.desc(F.col("operation") != "r"), F.desc("source_offset"))
                for table in KEYS:
                    latest = (ranked.where(F.col("table") == table)
                              .withColumn("state_rank", F.row_number().over(state_order))
                              .where(F.col("state_rank") == 1).select(*STATE_COLUMNS))
                    merge(spark, f"{silver_root.rstrip('/')}/{table}", latest,
                          "t.source_id = s.source_id", update=True)
            finally:
                ranked.unpersist()
            merge(spark, quarantine_path, records.where(F.col("outcome") == "rejected"), DELIVERY)
            # Update the audit last. A failure before this point can replay the state and quarantine merges.
            merge(spark, metrics_path, audit, DELIVERY)
            summary = [row.asDict() for row in aggregate(records).collect()]
            print(json.dumps({"silver_batch": batch_id, "quality": summary}), flush=True)
        finally:
            records.unpersist()

    writer = (spark.readStream.format("delta").load(bronze_path).writeStream
              .option("checkpointLocation", checkpoint).foreachBatch(microbatch))
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime="30 seconds")
    query = writer.start()
    if available_now:
        query.awaitTermination()
    return query


def aggregate(metrics):
    return metrics.groupBy("source_topic", "outcome", "reason").agg(
        F.count("*").alias("unique_deliveries"), F.sum("delivery_copies").alias("bronze_rows")
    )


def main():
    import argparse

    from bronze.main import session

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("bronze", "silver", "checkpoint", "quarantine", "metrics"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--rules")
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    with session() as spark:
        query = process(spark, args.bronze, args.silver, args.checkpoint, args.quarantine,
                        args.metrics, Rules.load(args.rules) if args.rules else Rules(),
                        available_now=not args.continuous)
        if args.continuous:
            query.awaitTermination()


if __name__ == "__main__":
    main()
