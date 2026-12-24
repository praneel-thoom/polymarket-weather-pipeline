"""Local simulation of Delta small files and checkpoint growth (no AWS).

Simulates polling one market every 30 seconds (2,880 rows a day) into a local Delta table, four ways:
  baseline                 one commit per poll (the old behaviour), no auto-compaction
  trigger_10min            one commit per 10-minute trigger (20 rows), no auto-compaction
  autocompact              one commit per poll, auto-compaction on
  trigger_and_autocompact  10-minute trigger and auto-compaction (the new settings)

Each commit is a direct append, so a simulated day runs in minutes; a streaming micro-batch makes the
same kind of commit. Log retention is not exercised: log files are only cleaned up after the retention
period, which a simulated day does not reach.

Needs PySpark, delta-spark and Java 17:
    JAVA_HOME=... python scripts/simulate_small_files.py --out results.json [--days 1] [--workdir DIR]
"""
import argparse
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from delta_settings import TABLE_PROPERTIES  # noqa: E402

POLL_SECONDS = 30
ROWS_PER_DAY = 24 * 3600 // POLL_SECONDS
TOKEN_ID = "42720822307141028194547821734867004050436183856119350616784794533947314314892"
SCENARIOS = {
    "baseline": {"rows_per_commit": 1, "autocompact": False},
    "trigger_10min": {"rows_per_commit": 20, "autocompact": False},
    "autocompact": {"rows_per_commit": 1, "autocompact": True},
    "trigger_and_autocompact": {"rows_per_commit": 20, "autocompact": True},
}


def build_spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (SparkSession.builder.master("local[2]").appName("small-files-simulation")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false"))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def measure(spark, path):
    from delta.tables import DeltaTable

    log = Path(path) / "_delta_log"
    # Hidden .crc checksum files are written by the local Hadoop filesystem only, not on S3.
    files = [f for f in log.iterdir() if f.is_file() and not f.name.startswith(".")]
    checkpoints = [f for f in files if f.name.endswith(".checkpoint.parquet")]
    detail = DeltaTable.forPath(spark, path).detail().first()
    history = DeltaTable.forPath(spark, path).history().groupBy("operation").count().collect()
    return {
        "version": spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"],
        "data_files_on_disk": sum(1 for f in Path(path).glob("[!.]*.parquet")),
        "live_files": detail["numFiles"],
        "delta_log_files": len(files),
        "delta_log_bytes": sum(f.stat().st_size for f in files),
        "commit_json_files": sum(1 for f in files if f.suffix == ".json"),
        "checkpoint_files": len(checkpoints),
        "checkpoint_bytes": sum(f.stat().st_size for f in checkpoints),
        "operations": {r["operation"]: r["count"] for r in history},
    }


def run(spark, name, rows_per_commit, autocompact, days, workdir):
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    schema = StructType([StructField("ts", StringType()), StructField("market_id", StringType()),
                         StructField("token_id", StringType()), StructField("yes_price", DoubleType()),
                         StructField("event_time", TimestampType())])
    path = str(Path(workdir) / name)
    shutil.rmtree(path, ignore_errors=True)
    props = dict(TABLE_PROPERTIES, **{"delta.autoOptimize.autoCompact": str(autocompact).lower()})
    props_sql = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
    spark.sql(f"CREATE TABLE delta.`{path}` (ts STRING, market_id STRING, token_id STRING, "
              f"yes_price DOUBLE, event_time TIMESTAMP) USING DELTA TBLPROPERTIES ({props_sql})")

    start = datetime(2026, 8, 2, tzinfo=timezone.utc)
    total = ROWS_PER_DAY * days
    marks = {int(total * q / 4) for q in range(1, 4 * days + 1)}
    snapshots, began, row = [], time.time(), 0
    while row < total:
        batch = []
        for i in range(row, min(row + rows_per_commit, total)):
            t = start + timedelta(seconds=POLL_SECONDS * i)
            batch.append((t.isoformat(), "cat5_hurricane_us_2026", TOKEN_ID, 0.12 + (i % 7) / 1000, t))
        spark.createDataFrame(batch, schema).coalesce(1).write.format("delta").mode("append").save(path)
        row += len(batch)
        if row in marks:
            snap = measure(spark, path)
            snap.update(rows=row, simulated_hours=round(row * POLL_SECONDS / 3600, 1),
                        seconds=round(time.time() - began, 1))
            snapshots.append(snap)
            print(name, json.dumps({k: v for k, v in snap.items() if k != "operations"}), flush=True)
    rows = spark.read.format("delta").load(path).count()
    assert rows == total, (name, rows, total)
    return {"rows_per_commit": rows_per_commit, "autocompact": autocompact, "snapshots": snapshots}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True)
    parser.add_argument("--days", type=int, default=1)
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--only", nargs="*", choices=list(SCENARIOS))
    args = parser.parse_args()
    workdir = args.workdir or tempfile.mkdtemp(prefix="delta-sim-")
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    results = {"poll_seconds": POLL_SECONDS, "days": args.days, "spark": spark.version, "scenarios": {}}
    for name in args.only or SCENARIOS:
        results["scenarios"][name] = run(spark, name, days=args.days, workdir=workdir, **SCENARIOS[name])
        with open(args.out, "w") as handle:
            json.dump(results, handle, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
