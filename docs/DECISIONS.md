# Decisions

One page on the main choices. Every number cites the committed file it comes from; row counts are also in [`DATA_DICTIONARY.md`](DATA_DICTIONARY.md).

## Why DuckDB (with dbt)

- **The data fits on one laptop.** The full Polymarket bronze history is 46,594 rows (`data/raw/bronze_polymarket_events.parquet`), the half-hourly prices are 142,121 rows (`data/reference/prices_30min.parquet`), and the largest mart is 5,133 rows (`data/marts/mart_lead_lag.parquet`). A database server, or a Spark cluster, would only add things to run and pay for.
- **It reads the files where they are.** DuckDB queries parquet directly, and `delta_scan` reads Delta tables properly. A parquet wildcard over a Delta folder also reads files that OPTIMIZE replaced and the `_delta_log` checkpoints, which once produced a bogus null row.
- **dbt adds tests and lineage for free.** dbt-duckdb runs the models and tests in CI with no credentials, and writes the marts as parquet files (external materialization) that the dashboard and CI's mart comparison read.

## Why Kafka, and why this volume does not need it

- **Why it was used:** to learn streaming end to end: a producer, Kafka, Spark Structured Streaming, and a Delta medallion with checkpointed recovery and retry-safe MERGE.
- **The volume:** while the 30-second poller ran, one market produced 2,862 rows a day on each full day from Aug 3 to Aug 16 2026 (`data/raw/bronze_polymarket_events.parquet`). That is about one message every 30 seconds, which a single scheduled script handles easily.
- **What it cost:** committing every micro-batch left the bronze table with 45,067 commits and 4,471 checkpoints. Its checkpoints took 10.25 GB against 0.11 GB of data, and checkpoints were 97.9% of the 19.7 GB backup (`docs/backup_delta_stats.json`). In a local one-day simulation, a 10-minute trigger cut the `_delta_log` from 42.86 MB to 0.51 MB (`docs/small_files_simulation.json`).
- **What replaced it:** live collection is now a scheduled GitHub Actions batch job that writes monthly release assets, with keep-first merges and a freshness check (`.github/workflows/collect.yml`, `src/live_store.py`). The Kafka and Spark code stays in the repo for learning and is paused.
- **When Kafka would earn its place:** many markets streamed from the order-book websocket with several consumers. That needs an always-on host, so it is not built.

## What I would change

1. **Collect NHC products live** next to the market data. Today NHC comes only from batch backfills (`src/backfill_nhc.py`), so new storms cannot join the event study without a manual fetch.
2. **Keep trade counts from the start.** The committed price files have no trade counts, so the dashboard cannot apply the Phase 4 eligibility rule and can only show markets with price data in each storm window. The live collector now stores counts per 30 minutes.
3. **Re-run the pre-registered test on a season of live order books.** Thin trading is the main limitation: the median price at an outlook rise was 21.4 hours old (`analysis/results/staleness.csv`). Quotes and depth every 30 minutes would show whether markets reprice between trades.
4. **Start with batch, add streaming only when the volume needs it.** The small-files problem above came from streaming a volume that a cron job could handle.
5. **Keep the weather comparison separate until it is tested.** The marts line hourly weather up with prices, but no lead/lag test has been run on weather.
