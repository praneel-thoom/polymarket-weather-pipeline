"""Build data/sample from the Delta backup (read-only, via delta_scan) and write its manifest.

    python scripts/make_sample.py                  # extract samples from the backup, then write the manifest
    python scripts/make_sample.py --manifest-only  # recompute the manifest from the existing sample files

Weather tables are not sampled: the original live weather came from Tomorrow.io, whose terms
prohibit redistribution. Weather defects are tested with tests/fixtures/weather_bad_rows.csv.
"""
import argparse
import json
import os
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parent.parent
OUT = REPO / "data" / "sample"
BACKUP = Path.home() / "polymarket-local-backup"

WINDOWS = ("(event_time >= TIMESTAMPTZ '2026-07-14 00:00:00+00' "
           "AND event_time < TIMESTAMPTZ '2026-07-18 00:00:00+00') OR "
           "(event_time >= TIMESTAMPTZ '2026-08-02 00:00:00+00' "
           "AND event_time < TIMESTAMPTZ '2026-08-06 00:00:00+00') OR "
           "event_time IS NULL")
TABLES = {"silver_polymarket_events": "silver/polymarket_events",
          "bronze_polymarket_events": "bronze/polymarket_events"}


def extract(con):
    con.execute("LOAD delta")
    OUT.mkdir(parents=True, exist_ok=True)
    for name, path in TABLES.items():
        con.execute(f"COPY (SELECT * FROM delta_scan('{BACKUP / path}') WHERE {WINDOWS} "
                    f"ORDER BY event_time, market_id) "
                    f"TO '{OUT / name}.parquet' (FORMAT parquet, COMPRESSION zstd)")


def describe(con, name, path):
    s = f"read_parquet('{OUT / name}.parquet')"

    def q(sql):
        return con.execute(sql).fetchone()[0]

    defects = {
        "null_event_time_rows": q(f"SELECT count(*) FROM {s} WHERE event_time IS NULL"),
        "duplicate_key_extra_rows": q(f"SELECT count(*) - count(DISTINCT (event_time, market_id)) FROM {s}"),
        "exact_duplicate_extra_rows": q(
            f"SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT * FROM {s})) FROM {s}"),
        "duplicate_keys": q(
            f"SELECT count(*) FROM (SELECT event_time, market_id FROM {s} GROUP BY ALL HAVING count(*) > 1)"),
        "duplicate_keys_with_conflicting_values": q(
            f"SELECT count(*) FROM (SELECT event_time, market_id FROM {s} GROUP BY ALL "
            "HAVING count(*) > 1 AND count(DISTINCT yes_price) > 1)"),
    }
    if name.startswith("silver"):
        defects["moves_over_5pct"] = q(f"SELECT count(*) FROM {s} WHERE abs(price_change_pct) > 5")
    defects["gap_between_windows"] = "no rows Jul 18 to Aug 1 inclusive; this gap is real in the full backup too"
    return {
        "file": f"data/sample/{name}.parquet", "source_table": path, "key": ["event_time", "market_id"],
        "rows": q(f"SELECT count(*) FROM {s}"),
        "rows_jul14_17": q(f"SELECT count(*) FROM {s} WHERE event_time < TIMESTAMPTZ '2026-08-01 00:00:00+00'"),
        "rows_aug02_05": q(f"SELECT count(*) FROM {s} WHERE event_time >= TIMESTAMPTZ '2026-08-01 00:00:00+00'"),
        "min_event_time": str(q(f"SELECT min(event_time) FROM {s}")),
        "max_event_time": str(q(f"SELECT max(event_time) FROM {s}")),
        "known_defects": defects,
    }


def manifest(con):
    return {
        "source": "~/polymarket-local-backup (Delta tables, current snapshot, read with DuckDB delta_scan)",
        "created": "2026-12-24",
        "filter_utc": ["[2026-07-14 00:00, 2026-07-18 00:00)", "[2026-08-02 00:00, 2026-08-06 00:00)"],
        "transformations": "none: no dedup, no null filtering; sorted by event_time, market_id",
        "timestamp_type": "event_time is TIMESTAMPTZ (UTC); source files store INT96",
        "tables": {name: describe(con, name, path) for name, path in TABLES.items()},
        "removed": {
            "bronze_weather_forecasts, silver_weather_forecasts":
                "deleted 2026-12-24: the live rows came from Tomorrow.io, whose terms prohibit redistribution "
                "and storing the raw feed. Weather now comes from Open-Meteo (data/raw/weather_open_meteo.parquet).",
        },
        "weather_defect_fixture": {
            "file": "tests/fixtures/weather_bad_rows.csv",
            "covers": "made-up rows reproducing the km/h backfill unit bug and duplicate weather rows "
                      "(exact copies and a key whose copies disagree); tested in tests/test_quality_checks.py",
        },
        "not_in_sample": {
            "null_event_time": "none exist in any bronze or silver table of the backup; use a synthetic fixture",
            "optimize_replaced_files": "silver files removed by the Aug 2 OPTIMIZE runs but never vacuumed exist "
                                       "only on disk; delta_scan skips them",
            "delta_log_checkpoints": "silver/polymarket_events/_delta_log/*.checkpoint.parquet holds 95,945,803 rows; "
                                     "a recursive **/*.parquet glob reads them, which matches the null row "
                                     "(tick_count 95,945,803) once present in "
                                     "data/gold_snapshot/polymarket_windows.parquet",
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--manifest-only", action="store_true", help="skip extraction; describe existing files")
    args = parser.parse_args()
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    if not args.manifest_only:
        extract(con)
    result = manifest(con)
    with open(OUT / "manifest.json.tmp", "w") as handle:
        json.dump(result, handle, indent=2)
        handle.write("\n")
    os.replace(OUT / "manifest.json.tmp", OUT / "manifest.json")
    print(json.dumps({n: t["rows"] for n, t in result["tables"].items()}))


if __name__ == "__main__":
    main()
