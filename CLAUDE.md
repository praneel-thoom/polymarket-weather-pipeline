# CLAUDE.md

Tests whether Polymarket hurricane-market odds move before or after weather and NHC information.

## Architecture

- **Market data, live path (paused):** `src/poll_polymarket.py` → Kafka topic `polymarket_events` → `src/spark_stream.py` → Delta bronze on S3 → `src/silver_transform.py` → `silver/polymarket_events_v2` (cleaned rows only, insert-only MERGE on `event_time` plus `market_id`, safe to retry). Price changes and moves are computed in dbt; there is no Spark gold job. Both streams use a 10-minute trigger and the table settings in `src/delta_settings.py` (auto-compaction, 7-day log retention). Polymarket only; there is no streaming weather path.
- **Weather, batch only:** `src/backfill_weather.py` fetches hourly modelled historical conditions from the Open-Meteo archive (m/s, `pressure_msl`) into `data/raw/`.
- **Market history, batch:** `src/backfill_polymarket.py` calls the v2 `prices-history` endpoint and writes to `data/raw/`. There is no bronze loader yet.
- **Modelling:** dbt with DuckDB in `weather_markets/`. Staging reads `data/raw/bronze_polymarket_events.parquet` (deduplicated, up to Aug 17, change left null when the previous price is over 65 minutes old, because hourly backfill ticks jitter by a few seconds) and `data/raw/weather_open_meteo.parquet`. Marts are hourly and written as parquet to `data/marts/` (external materialization); `window_epoch` floors timestamps.
- **NHC and trades, batch (Phase 4):** `src/backfill_nhc.py` (Iowa State archive, resumable chunks), `src/find_storm_markets.py` (2025 markets), `src/backfill_trades.py` (no trader-identifying fields). `src/nhc_text.py` parses issue times from WMO headers; never use the synoptic-hour times in `nhc_outlooks_2026.csv` for lead/lag.
- **Live collection (Phase 3):** `.github/workflows/collect.yml` runs `src/live_collect.py` every 30 minutes (weather daily) and publishes monthly GitHub Release assets (`live-YYYY-MM`) through `src/live_store.py`: keep-first merge on each dataset's key, checks, upload then read back then delete the old asset. Never commit live data. Trade counts only, never individual trades. `.github/workflows/freshness.yml` runs `src/live_freshness.py` (coverage summary) and `dbt source freshness --select source:live`.
- **Serving:** `src/dashboard.py` (Streamlit) reads `data/marts/*.parquet`. Streamlit Cloud installs `src/requirements.txt`.
- **Checks:** `src/quality_checks.py` (duplicate keys, wind-unit batches), tested in `tests/`. `backfill_weather.py` fails on wrong reported units and only warns on a suspect wind median.
- **CI:** `.github/workflows/ci.yml` runs `make setup build test` and compares the rebuilt marts with the committed ones by content (`scripts/compare_marts.py`), and runs `tests/test_silver_spark.py` with Java 17 and `requirements-streaming.txt` (`REQUIRE_SPARK=1`, so it cannot skip there).
- **Small files:** `scripts/simulate_small_files.py` measures Delta file and checkpoint growth locally (Java 17, PySpark, delta-spark; no AWS).

### Data in the repo
- `data/raw/`: full Polymarket bronze history, and Open-Meteo weather from May 23 to Aug 17 2026.
- `data/sample/`: small Polymarket bronze and silver samples that keep their real defects; `manifest.json` lists the defect counts. Rebuild with `scripts/make_sample.py`.
- `data/reference/`: markets (2026, and 2025 in `markets_2025.csv`), 30-minute prices, NHC outlooks and advisories (`nhc_raw_2025.json`, `nhc_raw_2026.json`). `trades.parquet` is gitignored: commit only aggregated results.
- `analysis/`: `METHOD.md` (pre-registered Phase 4 method) and `market_rules.csv` (from `scripts/make_market_rules.py`).
- `data/marts/`: mart parquet files the dashboard serves, rebuilt by `make build`. Commit them when the models change.
- `tests/fixtures/weather_bad_rows.csv`: made-up rows for the km/h and duplicate-row bugs.

## How to run

```bash
make setup build test dashboard   # venv, dbt build, ruff + pytest + dbt test, Streamlit
pip install -r requirements-streaming.txt   # only for the Kafka/Spark jobs (Java 17)
python src/backfill_weather.py --start 2026-05-23 --end 2026-08-17 --out data/raw/weather_open_meteo.parquet
python src/backfill_polymarket.py --start 2026-12-21 --end 2026-12-22 [--token-id ... --market-id ...]
python src/backfill_nhc.py --start 2025-05-15 --end 2025-12-15 --out data/reference/nhc_raw_2025.json
python src/backfill_trades.py --markets data/reference/markets.csv data/reference/markets_2025.csv --out data/reference/trades.parquet
```

The backfill scripts refuse to overwrite existing files. Fine-grained Polymarket history only reaches back about 90 days.

## Rules

- One phase per branch.
- Run `make test` (ruff, pytest, dbt tests) before every commit. If the models change, run `make build` and commit `data/marts`, or CI fails.
- Never commit secrets.
- Never claim something in the README that the code does not do.
- Never read a Delta folder with a parquet wildcard. Use DuckDB's `delta_scan`. A wildcard also reads files that OPTIMIZE replaced, and `**/*.parquet` reads `_delta_log` checkpoints too: that is where the 95.9 million-row null row came from.
- Never commit Tomorrow.io data. Its terms prohibit redistributing or storing the raw feed. `tests/test_no_tomorrow_data.py` checks committable data files for its fields. `logs/` and `data/mart_*.csv` hold some, and are ignored by git.
- Keep the Open-Meteo attribution in the README and dashboard: "Weather data by Open-Meteo.com", with links to the site and to CC BY 4.0, and a note of what we changed. Call it modelled historical conditions, never forecasts.
- Phase 4 inputs and results are frozen: `tests/test_frozen_inputs.py` checks them against `analysis/frozen_inputs.sha256`. Live code must never write under `data/reference/`, `data/raw/` or `analysis/`.
- `~/polymarket-local-backup` is strictly read-only: never write, move, optimize, vacuum or delete anything there.
