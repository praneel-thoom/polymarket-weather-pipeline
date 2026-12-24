"""Silver: clean Polymarket bronze and append it to silver, safely enough to retry any batch.

Silver only cleans and appends event_time, market_id and yes_price. Price changes are computed in dbt
(stg_polymarket_events), so no state is kept in driver memory. Each batch drops nulls and exact
duplicates, leaves out keys whose prices disagree within the batch, and is written with an insert-only
MERGE on (event_time, market_id): a retried or replayed batch inserts nothing.

This query writes to a new path and checkpoint (silver/polymarket_events_v2); the old silver table had
a different schema and duplicated rows.
"""
import os

from pyspark.sql import functions as F

KEY = ["event_time", "market_id"]
COLUMNS = ["event_time", "market_id", "yes_price"]


def clean_batch(batch_df):
    """Return (clean rows, conflicting keys) for one batch of bronze rows."""
    rows = batch_df.select(*COLUMNS).where(" AND ".join(f"{c} IS NOT NULL" for c in COLUMNS)).distinct()
    conflicts = rows.groupBy(*KEY).count().where(F.col("count") > 1).select(*KEY)
    return rows.join(conflicts, KEY, "left_anti"), conflicts


def merge_batch(spark, batch_df, target_path):
    """Insert the batch's clean rows whose key is not in silver yet. Returns counts for logging."""
    from delta.tables import DeltaTable

    clean, conflicts = clean_batch(batch_df)
    clean = clean.cache()
    stats = {"clean_rows": clean.count(), "conflicting_keys_in_batch": conflicts.count()}

    if not DeltaTable.isDeltaTable(spark, target_path):
        clean.limit(0).write.format("delta").save(target_path)
    target = DeltaTable.forPath(spark, target_path)

    bounds = clean.agg(F.min("event_time").alias("lo"), F.max("event_time").alias("hi")).first()
    if bounds["lo"] is not None:
        existing = target.toDF().where(F.col("event_time").between(bounds["lo"], bounds["hi"]))
        stats["conflicting_keys_with_silver"] = (
            clean.alias("s").join(existing.alias("t"), KEY).where(F.col("s.yes_price") != F.col("t.yes_price")).count()
        )
    else:
        stats["conflicting_keys_with_silver"] = 0

    (target.alias("t")
     .merge(clean.alias("s"), " AND ".join(f"t.{c} = s.{c}" for c in KEY))
     .whenNotMatchedInsertAll()
     .execute())
    clean.unpersist()
    return stats


def build_session():
    from pyspark.sql import SparkSession

    from delta_settings import session_defaults

    builder = SparkSession.builder \
        .appName("SilverStream") \
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.environ['AWS_REGION']}.amazonaws.com") \
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY"]) \
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_KEY"]) \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    for key, value in session_defaults().items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def main():
    from delta_settings import TRIGGER, apply_table_properties

    bucket = os.environ["AWS_BUCKET"]
    bronze = f"s3a://{bucket}/bronze/polymarket_events"
    silver = f"s3a://{bucket}/silver/polymarket_events_v2"
    checkpoint = f"s3a://{bucket}/checkpoints/silver_polymarket_events_v2"

    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    apply_table_properties(spark, silver)

    def process(batch_df, batch_id):
        stats = merge_batch(spark, batch_df, silver)
        print(f"[silver batch {batch_id}] {stats}")

    query = spark.readStream.format("delta").load(bronze).writeStream \
        .foreachBatch(process) \
        .option("checkpointLocation", checkpoint) \
        .trigger(processingTime=TRIGGER) \
        .start()
    print(f"Silver streaming started: bronze -> {silver}, trigger {TRIGGER}.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
