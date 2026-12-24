import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from delta_settings import TRIGGER, apply_table_properties, session_defaults

polymarket_schema = StructType([
    StructField("ts", StringType()),
    StructField("market_id", StringType()),
    StructField("token_id", StringType()),
    StructField("yes_price", DoubleType())
])

builder = SparkSession.builder \
    .appName("PolymarketWeatherStream") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "io.delta:delta-spark_2.12:3.2.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.environ['AWS_REGION']}.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY"]) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_KEY"]) \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
for key, value in session_defaults().items():
    builder = builder.config(key, value)
spark = builder.getOrCreate()

spark.sparkContext.setLogLevel("WARN")
bronze_path = f"s3a://{os.environ['AWS_BUCKET']}/bronze/polymarket_events"
apply_table_properties(spark, bronze_path)

polymarket_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "polymarket_events") \
    .option("startingOffsets", "earliest") \
    .load()

polymarket_df = polymarket_raw \
    .select(from_json(col("value").cast("string"), polymarket_schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", to_timestamp(col("ts")))

polymarket_query = polymarket_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", f"s3a://{os.environ['AWS_BUCKET']}/checkpoints/bronze_polymarket_events") \
    .trigger(processingTime=TRIGGER) \
    .start(bronze_path)

print(f"Spark streaming started: Kafka -> {bronze_path}, trigger {TRIGGER}.")
polymarket_query.awaitTermination()