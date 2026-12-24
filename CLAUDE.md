# CLAUDE.md

Tests whether Polymarket hurricane-market odds move before or after weather and NHC information.

## Architecture

- **Market data, live path (paused):** `src/poll_polymarket.py` → Kafka topic `polymarket_events` → `src/spark_stream.py` → Delta bronze on S3 → `src/silver_transform.py` → silver → `src/gold_transform.py` → gold.
- **Weather, batch only:** `src/backfill_weather.py` fetches hourly modelled historical conditions from the Open-Meteo archive (m/s, `pressure_msl`) into `data/raw/`. The weather queries in `spark_stream.py` and `silver_transform.py` are inactive, because nothing produces to `weather_forecasts` any more.
- **Market history, batch:** `src/backfill_polymarket.py` calls the v2 `prices-history` endpoint and writes to `data/raw/`. There is no bronze loader yet.
- **Modelling:** dbt with DuckDB in `weather_markets/` (staging views, then marts).
- **Serving:** `src/dashboard.py` (Streamlit) reads `data/gold_snapshot/*.parquet`.
- **Checks:** `src/quality_checks.py` (duplicate keys, wind-unit batches), tested in `tests/`.

### Data in the repo
- `data/raw/`: full Polymarket bronze history, and Open-Meteo weather from May 23 to Aug 17 2026.
- `data/sample/`: small Polymarket bronze and silver samples that keep their real defects; `manifest.json` lists the defect counts. Rebuild with `scripts/make_sample.py`.
- `data/reference/`: markets, 30-minute prices, NHC outlooks and advisories.
- `data/gold_snapshot/`: what the dashboard serves. Market data is in 30-minute windows; weather is hourly.
- `tests/fixtures/weather_bad_rows.csv`: made-up rows for the km/h and duplicate-row bugs.

## How to run

```bash
pip install -r requirements.txt
streamlit run src/dashboard.py                      # snapshot dashboard
python -m pytest -q && ruff check src tests scripts # tests and lint
python src/backfill_weather.py --start 2026-05-23 --end 2026-08-17 --out data/raw/weather_open_meteo.parquet
python src/backfill_polymarket.py --start 2026-12-21 --end 2026-12-22 [--token-id ... --market-id ...]
```

The backfill scripts refuse to overwrite existing files. Fine-grained Polymarket history only reaches back about 90 days.

## Rules

- One phase per branch.
- Run the tests (and ruff) before every commit.
- Never commit secrets.
- Never claim something in the README that the code does not do.
- Never read a Delta folder with a parquet wildcard. Use DuckDB's `delta_scan`. A wildcard also reads files that OPTIMIZE replaced, and `**/*.parquet` reads `_delta_log` checkpoints too: that is where the 95.9 million-row null row came from.
- Never commit Tomorrow.io data. Its terms prohibit redistributing or storing the raw feed. `tests/test_no_tomorrow_data.py` checks committable data files for its fields. `logs/` and `data/mart_*.csv` hold some, and are ignored by git.
- Keep the Open-Meteo attribution in the README and dashboard: "Weather data by Open-Meteo.com", with links to the site and to CC BY 4.0, and a note of what we changed. Call it modelled historical conditions, never forecasts.
- `~/polymarket-local-backup` is strictly read-only: never write, move, optimize, vacuum or delete anything there.
