# weather_markets (dbt)

dbt project for the Polymarket weather pipeline, using DuckDB. Run it from the repo root with `make build` and `make test`, or from this folder with `dbt build --profiles-dir .`.

- `profiles.yml`: local DuckDB file `weather_markets.duckdb` (ignored by git).
- `models/staging/`: views over `../data/raw/bronze_polymarket_events.parquet` and `../data/raw/weather_open_meteo.parquet`.
- `models/marts/`: hourly marts, written as parquet to `../data/marts/` for the dashboard.
- `macros/window_epoch.sql`: floors a timestamp to the start of its window.
- `tests/`: generic tests (`unique_combination`, `between`) and singular tests (window flooring, stale price changes, whole-hour windows).
