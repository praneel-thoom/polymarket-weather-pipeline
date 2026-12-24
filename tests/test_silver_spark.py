"""Silver batches must be safe to retry: running the same batch twice must not add rows.

Needs PySpark, delta-spark and Java 17 (requirements-streaming.txt). Skips when they are missing,
unless REQUIRE_SPARK=1 is set, as it is in CI, where a missing dependency fails the test instead.
"""
import os
import sys
from datetime import datetime, timezone

import pytest

REQUIRE_SPARK = os.environ.get("REQUIRE_SPARK") == "1"

try:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType
except ImportError as error:  # pragma: no cover - depends on the environment
    if REQUIRE_SPARK:
        raise
    pytest.skip(f"Spark not installed: {error}", allow_module_level=True)

from silver_transform import merge_batch  # noqa: E402

BRONZE_SCHEMA = StructType([
    StructField("ts", StringType()),
    StructField("market_id", StringType()),
    StructField("token_id", StringType()),
    StructField("yes_price", DoubleType()),
    StructField("event_time", TimestampType()),
])


def at(minute):
    return datetime(2026, 8, 2, 0, minute, tzinfo=timezone.utc)


def bronze_row(minute, price, market="cat5"):
    event_time = at(minute) if minute is not None else None
    return (str(event_time), market, "token", price, event_time)


@pytest.fixture(scope="module")
def spark():
    # Workers must use the same Python as the driver, not whatever python3 is first on PATH.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = (SparkSession.builder.master("local[1]").appName("silver-test")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def batch(spark):
    rows = [
        bronze_row(0, 0.10),
        bronze_row(1, 0.11),
        bronze_row(2, 0.12),
        bronze_row(1, 0.11),            # exact duplicate of minute 1
        bronze_row(3, 0.13),            # conflicting key: minute 3 has two prices
        bronze_row(3, 0.99),
        bronze_row(None, 0.50),         # null event_time
        bronze_row(4, 0.14, market=None),  # null market_id
    ]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def silver_rows(spark, path):
    return sorted((r.event_time, r.market_id, r.yes_price) for r in spark.read.format("delta").load(path).collect())


def test_same_batch_twice_adds_nothing(spark, batch, tmp_path):
    path = str(tmp_path / "silver")
    first = merge_batch(spark, batch, path)
    after_first = silver_rows(spark, path)
    second = merge_batch(spark, batch, path)
    after_second = silver_rows(spark, path)

    assert len(after_first) == 3
    assert after_second == after_first
    assert first["conflicting_keys_in_batch"] == 1 and second["conflicting_keys_in_batch"] == 1


def test_duplicates_nulls_and_conflicts_are_left_out(spark, batch, tmp_path):
    path = str(tmp_path / "silver")
    merge_batch(spark, batch, path)
    rows = silver_rows(spark, path)
    minutes = [event_time.minute for event_time, _, _ in rows]

    assert minutes == [0, 1, 2]                      # one copy of minute 1, no minute 3 or 4
    assert all(market == "cat5" for _, market, _ in rows)


def test_later_conflicting_price_does_not_replace_silver(spark, tmp_path):
    path = str(tmp_path / "silver")
    merge_batch(spark, spark.createDataFrame([bronze_row(0, 0.10)], BRONZE_SCHEMA), path)
    stats = merge_batch(spark, spark.createDataFrame([bronze_row(0, 0.20), bronze_row(5, 0.15)], BRONZE_SCHEMA), path)

    assert stats["conflicting_keys_with_silver"] == 1
    assert [(r[0].minute, r[2]) for r in silver_rows(spark, path)] == [(0, 0.10), (5, 0.15)]
