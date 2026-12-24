import duckdb, json, os
REPO="/Users/praneelt/polymarket-weather-pipeline"; OUT=f"{REPO}/data/sample"; B="/Users/praneelt/polymarket-local-backup"
os.makedirs(OUT, exist_ok=True)
con = duckdb.connect(); con.execute("LOAD delta; SET TimeZone='UTC'")
W = ("(event_time >= TIMESTAMPTZ '2026-07-14 00:00:00+00' AND event_time < TIMESTAMPTZ '2026-07-18 00:00:00+00') OR "
     "(event_time >= TIMESTAMPTZ '2026-08-02 00:00:00+00' AND event_time < TIMESTAMPTZ '2026-08-06 00:00:00+00') OR event_time IS NULL")
tables = {"silver_polymarket_events": ("silver/polymarket_events", "market_id"),
          "silver_weather_forecasts": ("silver/weather_forecasts", "location_id"),
          "bronze_polymarket_events": ("bronze/polymarket_events", "market_id"),
          "bronze_weather_forecasts": ("bronze/weather_forecasts", "location_id")}
BACKFILL = "windDirection IS NULL AND weatherCode IS NULL"
man = {"source": "~/polymarket-local-backup (Delta tables, current snapshot, read with DuckDB delta_scan)",
       "created": "2026-12-24", "duckdb_version": duckdb.__version__,
       "filter_utc": ["[2026-07-14 00:00, 2026-07-18 00:00)", "[2026-08-02 00:00, 2026-08-06 00:00)"],
       "transformations": "none: no dedup, no unit fixes, no null filtering; sorted by event_time, key",
       "timestamp_type": "event_time is TIMESTAMPTZ (UTC); source files store INT96",
       "tables": {}}
for name, (path, key) in tables.items():
    f = f"{OUT}/{name}.parquet"
    con.execute(f"COPY (SELECT * FROM delta_scan('{B}/{path}') WHERE {W} ORDER BY event_time, {key}) TO '{f}' (FORMAT parquet, COMPRESSION zstd)")
    s = f"read_parquet('{f}')"
    q = lambda sql: con.execute(sql).fetchone()[0]
    t = {"file": f"data/sample/{name}.parquet", "source_table": path, "key": ["event_time", key],
         "rows": q(f"SELECT count(*) FROM {s}"),
         "rows_jul14_17": q(f"SELECT count(*) FROM {s} WHERE event_time < TIMESTAMPTZ '2026-08-01 00:00:00+00'"),
         "rows_aug02_05": q(f"SELECT count(*) FROM {s} WHERE event_time >= TIMESTAMPTZ '2026-08-01 00:00:00+00'"),
         "min_event_time": str(q(f"SELECT min(event_time) FROM {s}")), "max_event_time": str(q(f"SELECT max(event_time) FROM {s}")),
         "known_defects": {}}
    d = t["known_defects"]
    d["null_event_time_rows"] = q(f"SELECT count(*) FROM {s} WHERE event_time IS NULL")
    d["duplicate_key_extra_rows"] = q(f"SELECT count(*) - count(DISTINCT (event_time, {key})) FROM {s}")
    d["exact_duplicate_extra_rows"] = q(f"SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT * FROM {s})) FROM {s}")
    d["duplicate_keys"] = q(f"SELECT count(*) FROM (SELECT event_time, {key} FROM {s} GROUP BY ALL HAVING count(*) > 1)")
    if "weather" in name:
        d["backfill_rows_wind_kmh_and_surface_pressure"] = q(f"SELECT count(*) FROM {s} WHERE {BACKFILL}")
        d["backfill_rows_range"] = [str(x) for x in con.execute(f"SELECT min(event_time), max(event_time) FROM {s} WHERE {BACKFILL}").fetchone()]
        if name.startswith("silver"):
            d["backfill_rows_wind_severity_gale_or_worse"] = q(f"SELECT count(*) FROM {s} WHERE {BACKFILL} AND wind_severity IN ('GALE','HURRICANE')")
        d["backfill_identification"] = "windDirection IS NULL AND weatherCode IS NULL (backfill script hardcodes both to null)"
        d["live_starts"] = str(q(f"SELECT min(event_time) FROM {s} WHERE NOT ({BACKFILL})"))
    else:
        d["duplicate_keys_with_conflicting_values"] = q(f"SELECT count(*) FROM (SELECT event_time, market_id FROM {s} GROUP BY ALL HAVING count(*) > 1 AND count(DISTINCT yes_price) > 1)")
        if name.startswith("silver"):
            d["moves_over_5pct"] = q(f"SELECT count(*) FROM {s} WHERE abs(price_change_pct) > 5")
    d["gap_between_windows"] = "no rows Jul 18 to Aug 1 inclusive; this gap is real in the full backup too"
    man["tables"][name] = t
man["not_in_sample"] = {
    "null_event_time": "none exist in any bronze or silver table of the backup; use a synthetic fixture",
    "optimize_replaced_files": "silver files removed by the Aug 2 OPTIMIZE runs but never vacuumed exist only on disk; delta_scan skips them",
    "delta_log_checkpoints": "silver/polymarket_events/_delta_log/*.checkpoint.parquet holds 95,945,803 rows; a recursive **/*.parquet glob reads them and produced the null row (tick_count 95,945,803) in data/gold_snapshot/polymarket_windows.parquet",
    "units_note": "backfill weather windSpeed/windGust are km/h (Open-Meteo default) and pressureSeaLevel is Open-Meteo surface_pressure; live rows are Tomorrow.io m/s and sea-level pressure"}
json.dump(man, open(f"{OUT}/manifest.json", "w"), indent=2)
print(json.dumps(man, indent=2))
