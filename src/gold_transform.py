import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import abs as spark_abs
from pyspark.sql.functions import col
from pyspark.sql.functions import round as spark_round

spark = SparkSession.builder \
    .appName("GoldTransform") \
    .config("spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.environ['AWS_REGION']}.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY"]) \
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_KEY"]) \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

poly_silver = spark.read.format("delta").load(f"s3a://{os.environ['AWS_BUCKET']}/silver/polymarket_events")

significant_moves = poly_silver \
    .filter(spark_abs(col("price_change_pct")) > 5) \
    .withColumn("abs_change_pct", spark_round(spark_abs(col("price_change_pct")), 2)) \
    .select(
        "event_time", "market_id", "yes_price",
        "price_change", "price_change_pct", "abs_change_pct", "price_direction"
    ) \
    .orderBy("event_time")

significant_moves.write.format("delta").mode("overwrite").save(f"s3a://{os.environ['AWS_BUCKET']}/gold/significant_moves")
print(f"Significant price moves: {significant_moves.count()}")
significant_moves.show(10)

print("Gold layer complete.")
