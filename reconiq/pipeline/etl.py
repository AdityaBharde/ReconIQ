"""Default ETL engine. All row-level transformations execute inside Spark SQL."""
import hashlib
import os
from pathlib import Path
from functools import reduce

_SESSION = None


def session():
    global _SESSION
    if _SESSION is None:
        from pyspark.sql import SparkSession
        _SESSION = (SparkSession.builder.appName("ReconIQ")
                    .master(os.getenv("RECON_MASTER", "local[2]"))
                    .config("spark.ui.enabled", "false")
                    .config("spark.sql.shuffle.partitions", "6")
                    .config("spark.sql.session.timeZone", "UTC")
                    .config("spark.sql.parquet.enableVectorizedReader", "true")
                    .config("spark.driver.bindAddress", "127.0.0.1")
                    .config("spark.driver.host", "127.0.0.1")
                    .getOrCreate())
        _SESSION.sparkContext.setLogLevel("ERROR")
    return _SESSION


def transform(db, batch, manifest):
    from pyspark.sql import functions as F
    spark = session()
    columns = "id account day category currency amount".split()
    layers = Path("work/layers") / batch
    frames = []
    for src, path, checksum in manifest:
        uri = path.resolve().as_uri()
        source = (spark.read.option("header", True).option("mode", "FAILFAST").csv(uri)
                  if path.suffix == ".csv" else spark.read.parquet(uri))
        raw = (layers / "raw" / src).resolve().as_uri()
        source.write.mode("overwrite").parquet(raw)
        with path.open("rb") as handle:
            if hashlib.file_digest(handle, "sha256").hexdigest() != checksum:
                raise ValueError("Source changed during processing")
        frames.append(spark.read.parquet(raw).select(
            F.lit(batch).alias("batch"), F.lit(src).alias("src"),
            *[F.trim(F.col(c).cast("string")).alias(c) for c in columns]))
    reduce(lambda a,b: a.unionByName(b),frames).createOrReplaceTempView("incoming")
    sql = (Path(__file__).resolve().parents[2] / "sql/spark.sql").read_text(encoding="utf-8-sig")
    validate, reconcile = sql.split("-- RECONCILE")
    standard = layers / "standardized"
    curated = layers / "curated"
    spark.sql(validate).write.mode("overwrite").parquet(standard.resolve().as_uri())
    staged = spark.read.parquet(standard.resolve().as_uri())
    staged.createOrReplaceTempView("staged")
    spark.sql(reconcile).write.mode("overwrite").parquet(curated.resolve().as_uri())
    for folder, table in [(standard,"standardized"),(curated,"reconciliation")]:
        db.execute("create or replace temp view output_rows as select * from read_parquet('" +
                   folder.as_posix() + "/part-*.parquet')")
        db.execute(f"create table if not exists {table} as select * from output_rows limit 0")
        db.execute(f"insert into {table} by name select * from output_rows")
    db.execute("""insert or ignore into dates select distinct d from standardized where d is not null;
        create or replace view quarantine as select * from standardized where rule is not null;
        create or replace view facts as select batch,src,id,account,d as day,category,currency,money as amount
          from standardized where rule is null;""")
