# Polymarket Weather Pipeline

Result: no reliable lead. Across 55 NHC outlook rises in 29 storm clusters (2025 and 2026, excluding Isaias, the storm that prompted the question), Polymarket storm markets did not move reliably more in the 24 hours before NHC raised formation odds than at comparable times: +0.013 log-odds against placebo, 95% CI [−0.032, +0.056], p = 0.61. Trading is thin (the median price at the event was 21 hours old), so this test could miss a small or brief lead.

Numbers: the primary row of [`analysis/results/summary.csv`](analysis/results/summary.csv) and [`analysis/results/staleness.csv`](analysis/results/staleness.csv). The method was written in [`analysis/METHOD.md`](analysis/METHOD.md) and committed before any result was computed; the analysis is [`src/lead_lag.py`](src/lead_lag.py) and the notebook [`analysis/lead_lag.ipynb`](analysis/lead_lag.ipynb).

![Market price path around NHC outlook rises against comparable placebo times](docs/img/outlook_rise_event_study.png)

*Mean change in log-odds of each event's markets, relative to the price at the outlook, around the 55 outlook rises, against the mean at comparable placebo times. The test compares the 24-hour change before the outlook with its placebo expectation. Data: [`analysis/results/paths.csv`](analysis/results/paths.csv); drawn by `scripts/make_readme_chart.py`.*

**[Dashboard](https://thoom-polymarket-weather.streamlit.app)**: pick a storm and see market prices, NHC outlooks and advisories on one timeline, for the 8 storms of 2026 with committed price data.

[![Data freshness](https://github.com/praneel-thoom/polymarket-weather-pipeline/actions/workflows/freshness.yml/badge.svg)](https://github.com/praneel-thoom/polymarket-weather-pipeline/actions/workflows/freshness.yml) Live collection of Polymarket and Open-Meteo data runs on GitHub Actions ([below](#live-collection-github-actions)). Red means live data is late or missing; the run page shows which dataset and the 30-minute slot coverage.

***

## The Question

**Main question: do Polymarket hurricane-market odds move before NHC information?** If traders react before the National Hurricane Center raises its formation odds or starts advisories, the market carries information NHC has not yet published. A null result would not show that it simply follows NHC, only that this test found no lead. This is answered above with a pre-registered event study.

**Untested: the weather comparison.** The dbt marts line the Cat 5 landfall market's hourly price up with modelled weather for Miami, New Orleans and Houston, but no lead/lag test has been run on weather, so this repository makes no claim about whether odds move before or after weather changes.

## How the test works

Full rules in [`analysis/METHOD.md`](analysis/METHOD.md).

- **Events.** An outlook rise is an NHC Atlantic outlook whose highest 7-day formation chance is at least 20 points above the lowest chance in the previous 24 hours, timed from the first outlook of the rise. Issue times come from each bulletin's WMO header (`src/nhc_text.py`). First advisories and category rises are secondary events.
- **Markets.** For each event, Polymarket storm markets with a clear direction that had at least 3 trades from 8 days to 24 hours before the event, chosen from trades before the pre-event window only. Trades are in `data/reference/trades.parquet`, which is not committed; only aggregated results are.
- **Measure.** The signed change in log-odds over the 24 hours before the event, minus the expected change at routine outlook times in the same year and within 30 days, at least 48 hours from any event.
- **Uncertainty.** The estimate is the mean over storm clusters. The 95% CI comes from 10,000 bootstrap resamples of clusters, and the p-value from 5,000 placebo draws.
- **Isaias** (Oct 2026) prompted the question, so it is left out of every test and shown only as an example in the notebook and the dashboard.

| Analysis (`analysis/results/summary.csv`) | Estimate | 95% CI | p | Events (storm clusters) |
| - | - | - | - | - |
| **Primary:** outlook rise, 24 h before, log-odds | +0.013 | [−0.032, +0.056] | 0.61 | 55 (29) |
| Secondary: outlook rise, 24 h after | +0.035 | [+0.006, +0.066] | 0.14 | 55 (29) |
| Secondary: first advisory, 24 h before | +0.056 | [−0.009, +0.117] | 0.14 | 22 (22) |
| Secondary: outlook rise, 24 h before, cents | +0.238 | [−0.344, +0.724] | 0.37 | 55 (29) |
| Descriptive: category rise, 24 h before (2025 only) | +0.182 | [+0.051, +0.314] | 0.0004 | 19 (5) |

Secondary rows are not corrected for multiple comparisons; the category-rise row rests on 5 storms and is descriptive only.

**Limitations.** Trading is thin: at an outlook rise the median price was 21.4 hours old, and 32% of event-market pairs had no trade in the 48-hour window (`analysis/results/staleness.csv`), which pulls measured moves toward zero. The outlook uses the basin-wide highest chance, which can miss or blur a single system's rise.

***

## Architecture

```mermaid
flowchart LR
    subgraph RESEARCH["Phase 4 event study (batch)"]
        NHCA["NHC outlooks and advisories<br/>Iowa State archive<br/>backfill_nhc.py"]
        TR["Polymarket trades<br/>backfill_trades.py<br/>(not committed)"]
        PH["Polymarket price history<br/>prices_30min.parquet"]
        REF[("data/reference")]
        LL["lead_lag.py<br/>pre-registered test"]
        RES[("analysis/results<br/>aggregated only")]
    end

    subgraph LIVE["Live collection (GitHub Actions)"]
        COL["collect.yml<br/>every 30 min; weather daily"]
        REL[("Release assets<br/>live-YYYY-MM")]
        FR["freshness.yml<br/>hourly, fails visibly"]
    end

    subgraph STREAM["Streaming (paused, kept for learning)"]
        PP["poll_polymarket.py"] --> K[("Kafka")] --> SS["spark_stream.py"] --> B[("Delta bronze/silver<br/>on S3")]
    end

    subgraph MODEL["dbt + DuckDB"]
        RAW[("data/raw<br/>bronze history,<br/>Open-Meteo weather")]
        MA[("data/marts")]
    end

    DASH["dashboard.py<br/>storm timelines"]

    NHCA --> REF
    TR --> REF
    PH --> REF
    REF --> LL --> RES
    COL --> REL --> FR
    B -. exported copy .-> RAW
    RAW --> MA
    REF --> DASH
    RAW --> DASH
    RES --> DASH
```

- **Event study:** NHC bulletins, Polymarket trades and price history are fetched in batch into `data/reference/`. `src/lead_lag.py` runs the pre-registered test and writes aggregated results to `analysis/results/`. These inputs and results are frozen (`tests/test_frozen_inputs.py`).
- **Dashboard:** reads only committed files: NHC bulletins, the half-hourly prices, the bronze history of the Cat 5 market, and the primary result.
- **Live collection:** Polymarket books, quotes and trade counts every 30 minutes, and Open-Meteo weather daily, into monthly release assets. NHC is not collected live.
- **Streaming (paused):** Polymarket prices once flowed through Kafka and Spark into Delta Lake on S3. The bronze table was exported to `data/raw/bronze_polymarket_events.parquet`, which dbt models with the Open-Meteo weather file.

***

## Data Sources

| Source | What it provides | Cadence |
| - | - | - |
| [NHC](https://www.nhc.noaa.gov/) via the [Iowa State IEM archive](https://mesonet.agron.iastate.edu/) | Atlantic outlooks (TWOAT) and public advisories (TCPAT1–5), raw text, 2025 and 2026 seasons. Stored in `data/reference/nhc_raw_*.json` | Batch, `backfill_nhc.py` |
| [Polymarket data API](https://docs.polymarket.com) trades | Trades of 2025 and 2026 storm markets, without trader fields. `data/reference/trades.parquet`, **not committed** | Batch, `backfill_trades.py` |
| [Polymarket CLOB API](https://docs.polymarket.com) | Live midpoint odds on Cat 5 hurricane US landfall (paused streaming path); order books for live collection | Every 30 seconds while streaming; every 30 minutes on GitHub Actions |
| [Polymarket price history](https://data-api.polymarket.com/v2/prices-history) | Historical odds, including the half-hourly prices in `data/reference/prices_30min.parquet`. Fine-grained history reaches back only about 90 days | Batch, `backfill_polymarket.py` |
| [Open-Meteo](https://open-meteo.com/) archive | Hourly modelled historical conditions for Miami, New Orleans, and Houston: wind speed and gusts (m/s), sea-level pressure, humidity, temperature. Stored in `data/raw/weather_open_meteo.parquet` (May 23 to Aug 17 2026) | Batch, `backfill_weather.py` |

***

## Live collection (GitHub Actions)

A scheduled GitHub Actions job (`.github/workflows/collect.yml`, `src/live_collect.py`) collects without AWS or any paid service:

| Dataset | What | When | Key |
| - | - | - | - |
| `markets` | Open Atlantic storm markets found by search, filtered by `src/live_rules.py` | every run | market and month |
| `books` | Top 10 levels of each side of the YES order book | every 30 minutes | token, slot, side, level |
| `quotes` | Best bid and ask, mid, spread, depth within 5 cents | every 30 minutes | token, slot |
| `trade_counts` | Number of trades and volume per market per 30-minute window. **No individual trades are stored** | every 30 minutes, closed windows only | market, window end |
| `runs` | One row per 30-minute slot that ran: markets, books, errors | every 30 minutes | slot |
| `weather` | Open-Meteo hourly modelled historical conditions, last 3 complete days | daily | city, hour |

- **Where it goes.** Monthly [GitHub Release](https://github.com/praneel-thoom/polymarket-weather-pipeline/releases) assets in this repo (`live-YYYY-MM`, one parquet file per dataset), never git commits, so cloning the repo does not grow with the data. There is no retention limit. Each tracked market adds 20 order-book rows (10 levels a side, `BOOK_LEVELS` in `src/live_collect.py`), 1 quote row and 1 trade-count row per 30-minute slot.
- **Reruns add nothing.** Each run downloads the month's asset, appends its rows and keeps the first row for each key. It checks that keys are unique, columns are unchanged and the row count has not fallen, then uploads under a new name and downloads it again to compare the bytes. Only then does it delete the assets it read; if the upload or the comparison fails, it deletes the new asset instead and keeps the old one. A store error (other than a month with no release yet) stops the run rather than being read as an empty month, and a concurrency group stops two runs writing at once. Weather hours with any missing value are left for a later run to store complete.
- **Two times on every row:** the time the information describes (slot, book timestamp, window end, weather hour) and `ingested_utc`.
- **Freshness fails visibly.** `.github/workflows/freshness.yml` runs hourly: `dbt source freshness` (`weather_markets/models/live/sources.yml`) errors when Polymarket data is over 4 hours old or weather over 3 days old, which turns the badge above red and makes GitHub send a failed-run email. The run summary lists the latest fetch per dataset and the expected against captured 30-minute slots for the last day, the last week and since collection began. A slot counts as captured only if its run stored order books.
- **GitHub cron is best effort.** Scheduled runs can start late or be skipped when Actions is busy. A late run counts for the slot it starts in; a skipped one shows as a missing slot in the coverage table. Trade counts fill windows missed in the last 24 hours on the next run. GitHub also disables scheduled workflows in a public repo after 60 days without a commit (it emails first), which would stop both collection and the freshness check.
- **Phase 4 stays frozen.** The live code never writes under `data/reference/`, `data/raw/` or `analysis/` (checked in code and tests), uses its own market rules, and `tests/test_frozen_inputs.py` checks the SHA-256 of every pre-registered Phase 4 input and result against `analysis/frozen_inputs.sha256`.
- Only Polymarket and Open-Meteo are collected live. NHC products are not, so new storms cannot be added to the Phase 4 event study from this job alone.

## Pipeline Layers (streaming, paused)

| Layer | Contents | Script |
| - | - | - |
| **Bronze** | Raw Polymarket events from Kafka, written to Delta Lake on S3 as-is, every 10 minutes | `spark_stream.py` |
| **Silver** | Cleaned `event_time`, `market_id` and `yes_price`: nulls and duplicates dropped, keys with conflicting prices left out, written with an insert-only MERGE so a retried batch adds nothing | `silver_transform.py` |
| **Gold** | The dbt marts. Price changes and moves over 5% are computed in dbt, not Spark | `weather_markets/` |

***

## dbt Models

```mermaid
flowchart LR
    subgraph SRC["SOURCES (data/raw)"]
        SPM[("bronze_polymarket_events<br/>.parquet")]
        SWX[("weather_open_meteo<br/>.parquet")]
    end

    subgraph STG["STAGING (views)"]
        SPE["stg_polymarket_events<br/>deduplicated prices,<br/>change from previous price"]
        SWF["stg_weather_forecasts<br/>wind, pressure, humidity,<br/>temperature (hourly)"]
    end

    subgraph MARTS["MARTS (data/marts)"]
        LL["mart_lead_lag<br/>hourly windows<br/>market price joined to weather<br/>3 Gulf Coast cities"]
        SA["mart_signal_accuracy<br/>moves over 5%<br/>by direction and magnitude"]
    end

    SPM ==> SPE
    SWX ==> SWF
    SPE ==> LL
    SWF ==> LL
    SPE ==> SA
```

| Model | Layer | Purpose |
| - | - | - |
| `stg_polymarket_events` | Staging view | Distinct prices up to Aug 17 2026, with the change from the previous price. The change is left empty when that price is more than 65 minutes old |
| `stg_weather_forecasts` | Staging view | Typed view over the Open-Meteo file (the name predates the switch to modelled conditions) |
| `mart_lead_lag` | Mart | Hourly windows: average market price joined to each city's weather |
| `mart_signal_accuracy` | Mart | Count and size of price moves over 5%, by direction |

dbt tests check that each price is unique per timestamp and market, that keys are never null, that prices lie between 0 and 1, that weather is unique per hour and city with plausible wind (0 to 60 m/s), pressure (870 to 1,085 hPa), humidity and temperature, that no change compares against a price more than 65 minutes old, that window assignment floors rather than rounds, and that each mart window holds exactly one weather row per city.

***

## Engineering Notes

- **Checkpointed recovery.** The streaming queries write checkpoints to S3, so a restarted job resumes from its last committed offset.
- **Retry-safe silver.** Each silver batch is written with an insert-only Delta MERGE on `event_time` plus `market_id`, so a retried or replayed batch inserts nothing. A Spark test runs the same batch twice, with a duplicate row and a conflicting key, and checks the row count does not change.
- **Compaction.** The bronze and silver tables use Delta auto-compaction, so small files are merged as they are written, without a scheduler. `compact_silver.py` runs a full OPTIMIZE and a VACUUM with the 7-day default retention and the safety check on.
- **Small files and checkpoint growth.** The live run committed every micro-batch, and every tenth commit wrote a checkpoint listing every live file. In the backup, the bronze Polymarket table reached version 45,067 and holds 0.11 GB of data but 10.25 GB of checkpoints (4,471 of them), and 97.9% of the 19.7 GB backup is checkpoints (`docs/backup_delta_stats.json`, measured read-only by `scripts/measure_backup.py`). Both streams now use a 10-minute trigger and Delta auto-compaction (`src/delta_settings.py`).

  **Local simulation, not production.** `scripts/simulate_small_files.py` replays one day of polling (one row every 30 seconds, 2,880 rows) into a local Delta table with Spark 3.5.3 and Delta 3.2.0, measured after 24 simulated hours (raw results, including 6, 12 and 18 hours: `docs/small_files_simulation.json`):

  | Scenario | Commits | Live data files | `_delta_log` size | Checkpoint files | Checkpoint size |
  | - | - | - | - | - | - |
  | Before: commit every poll | 2,880 | 2,880 | 42.86 MB | 288 | 39.75 MB |
  | 10-minute trigger only | 144 | 144 | 0.51 MB | 14 | 0.35 MB |
  | Auto-compaction only | 2,938 | 38 | 27.50 MB | 293 | 23.64 MB |
  | After: both | 146 | 46 | 0.52 MB | 14 | 0.33 MB |

  - *Trigger change alone:* 20 times fewer commits, 20 times fewer data files, and a `_delta_log` about 84 times smaller (0.51 MB against 42.86 MB), because checkpoint cost grows with both the number of commits and the number of files each checkpoint lists.
  - *Auto-compaction alone:* live data files fall from 2,880 to 38 and checkpoints shrink by about 40%, but commits rise slightly (58 OPTIMIZE commits). The replaced files stay on disk until VACUUM, and their removal records stay in checkpoints for Delta's 7-day retention, so checkpoints still grow within the day.
  - *Both together:* in one day the result is almost the same as the trigger alone (46 live files rather than 144). The difference grows with time: without compaction, live files grow by 144 a day, while compaction keeps them bounded.
  - Not exercised: shorter log retention (7 days instead of 30) only removes log files older than the retention period, which a one-day simulation does not reach. Each commit is a direct append rather than a streaming micro-batch, and the files are on local disk rather than S3.
- **Backfill path.** The backfill scripts take date arguments and write new files to `data/raw`. They never overwrite an existing file, because fine-grained Polymarket history only reaches back about 90 days. The weather script fails if Open-Meteo reports units other than m/s and hPa.
- **Tests and CI.** `make test` runs ruff, pytest, and the dbt tests. GitHub Actions runs `make setup build test` on every pull request, checks that the committed marts match a rebuild (by content, with DuckDB), and runs the Spark silver test with Java 17.

***

## Weather data

Weather data by [Open-Meteo.com](https://open-meteo.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

**Changes:** we selected the variables and the three cities, renamed the columns, and requested wind in m/s and pressure at mean sea level. Values are otherwise unmodified. These are modelled historical conditions, not forecasts.

**Why the weather source changed.** The original live run (July 17 to August 17 2026) polled Tomorrow.io. Tomorrow.io's terms prohibit redistributing or storing its raw feed, so the repository no longer includes that data, and the poller and the streaming weather queries have been removed. All weather from May 23 to August 17 2026 was refetched from the Open-Meteo archive, and the dbt marts use it at hourly resolution. The dashboard no longer shows weather, because the weather comparison is untested.

***

## Quick Start

Builds the marts, runs the tests, and starts the dashboard. No AWS, Kafka, or Spark required.

**Requirements:** Python 3 (tested with 3.13) and `make`

```bash
git clone https://github.com/praneel-thoom/polymarket-weather-pipeline.git
cd polymarket-weather-pipeline
make setup build test dashboard
```

| Target | What it does |
| - | - |
| `make setup` | Creates `.venv` and installs `requirements.txt` |
| `make build` | `dbt build`: builds the staging views and writes the marts to `data/marts/`, running the dbt tests |
| `make test` | ruff, pytest, and the dbt tests |
| `make dashboard` | Starts the Streamlit dashboard |

***

## Full Streaming Setup

Kafka and Spark are kept for learning. The 30-second poller produced 2,862 rows a day for one market (full days Aug 3 to 16 2026 in `data/raw/bronze_polymarket_events.parquet`), which does not need them, and live collection runs as the batch GitHub Actions job above. The order-book websocket that would give them real work needs an always-on host, so it is not built.

**Requirements:** Python 3, Docker, Java 17, and an AWS account.

| Variable | Purpose |
| - | - |
| `AWS_ACCESS_KEY` | AWS access key for S3 |
| `AWS_SECRET_KEY` | AWS secret key for S3 |
| `AWS_BUCKET` | S3 bucket holding the Delta tables |
| `AWS_REGION` | Bucket region (`us-east-2`) |

```bash
pip install -r requirements-streaming.txt
docker compose up -d   # Kafka and Zookeeper

export AWS_ACCESS_KEY=your_key
export AWS_SECRET_KEY=your_secret
export AWS_BUCKET=your_bucket
export AWS_REGION=us-east-2

# Start the producer
python -u src/poll_polymarket.py >> logs/polymarket.log 2>&1 &

# Start the Spark stream (macOS shown, point JAVA_HOME at a Java 17 JDK)
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
python src/spark_stream.py

# Silver on S3 (gold is the dbt marts: make build)
python src/silver_transform.py
```

**Fetch history** (each script writes a new file and refuses to overwrite an existing one):

```bash
python src/backfill_weather.py --start 2026-05-23 --end 2026-08-17 --out data/raw/weather_open_meteo.parquet
python src/backfill_polymarket.py --start 2026-12-21 --end 2026-12-22   # defaults: Cat 5 market, 10-minute buckets
```

***

## Known Limitations

- The marts cover May 23 to Aug 17 2026. The dashboard covers the 8 storms of 2026 with committed price data; the 13 storms of 2025 have prices only in the uncommitted trades file. New live data goes to release assets (see [Live collection](#live-collection-github-actions)) and is not yet modelled.
- The dashboard shows markets with price data in each storm window. That is not the event study's eligibility rule, which needs trade counts the committed price files do not have.
- The weather comparison is untested.
- There is no market data from July 18 to August 1, when the pipeline was down.
- Prices before July 17 come from an hourly historical backfill, not the 30-second live poller.
- A price change is left empty when the previous price is more than 65 minutes old. The limit is 65 rather than 60 minutes because backfill prices arrive roughly hourly, a few seconds either side, and a strict hour would drop genuine hour-to-hour changes.
- The moves over 5% mix two kinds of change: hourly changes from the backfill before July 17, and 30-second changes from the live poller after it. A move over an hour and a move over 30 seconds are not comparable, so the counts by period should not be read as a change in market behaviour.
- The marts hold one market (Cat 5 hurricane US landfall) and three Gulf Coast cities.
- Weather is hourly modelled historical conditions from Open-Meteo, not forecasts and not station observations, so it cannot show when a forecast changed.

***

## Project Structure

```
src/
├── poll_polymarket.py       Polymarket CLOB producer
├── spark_stream.py          Spark Structured Streaming job (Kafka to bronze)
├── silver_transform.py      Silver layer: cleaned rows, retry-safe MERGE
├── delta_settings.py        Trigger and Delta table settings for both streams
├── compact_silver.py        Full OPTIMIZE and 7-day VACUUM for bronze and silver
├── backfill_polymarket.py   Polymarket price history (v2 endpoint) to data/raw
├── backfill_weather.py      Open-Meteo hourly modelled conditions to data/raw
├── quality_checks.py        Duplicate-key and wind-unit checks
├── live_collect.py          Live collector: markets, books, quotes, trade counts, weather
├── live_store.py            Keep-first merges and monthly release assets
├── live_freshness.py        Freshness and 30-minute slot coverage summary
├── live_rules.py            Which open markets the live collector tracks
├── backfill_nhc.py          NHC outlooks and advisories (Iowa State archive)
├── backfill_trades.py       Polymarket trades without trader fields (not committed)
├── find_storm_markets.py    2025 storm markets
├── nhc_text.py              Issue times and fields from NHC bulletins
├── lead_lag.py              Phase 4 event study (analysis/METHOD.md)
├── storm_timeline.py        Storm timelines for the dashboard, from committed files
└── dashboard.py             Streamlit dashboard: one storm at a time

weather_markets/             dbt project (profiles.yml included)
├── models/staging/          Staging views over data/raw
├── models/marts/            Lead-lag and signal accuracy marts
├── models/live/             Live sources for dbt source freshness
├── macros/window_epoch.sql  Floors timestamps to window starts
└── tests/                   Generic and singular dbt tests

data/
├── raw/                     Bronze Polymarket history, Open-Meteo weather
├── marts/                   Mart parquet files built by dbt
├── sample/                  Small Polymarket samples with their real defects
└── reference/               Markets, 30-minute prices, NHC outlooks and advisories

tests/                       pytest tests and fixtures
scripts/                     Sample, chart, data dictionary and backup-measurement scripts, mart comparison, small-files simulation
analysis/                    METHOD.md, market rules, notebook, frozen results
docs/                        DECISIONS.md, DATA_DICTIONARY.md, README chart, small-files and backup measurements
.github/workflows/ci.yml     CI: make setup build test, mart comparison, Spark test
.github/workflows/collect.yml    Live collection every 30 minutes, weather daily
.github/workflows/freshness.yml  Hourly freshness check and coverage summary
Makefile                     setup, build, test, dashboard
docker-compose.yml           Kafka and Zookeeper
```

***

## Tech Stack

| Layer | Technology |
| - | - |
| Ingestion | Python producers and batch scripts |
| Messaging | Apache Kafka (Docker Compose) |
| Stream processing | Spark Structured Streaming |
| Storage | Delta Lake medallion on AWS S3 (paused); parquet files in the repo |
| Transformation | dbt with DuckDB adapter |
| Testing | pytest, ruff, dbt tests, GitHub Actions |
| Dashboard | Streamlit Community Cloud |
| Data sources | Polymarket Gamma, CLOB and data APIs, NHC (Iowa State archive), Open-Meteo |
| Live collection | GitHub Actions, GitHub Release assets |

***

## More

- [`docs/DECISIONS.md`](docs/DECISIONS.md): why DuckDB, why Kafka and why it is not needed at this volume, what I would change.
- [`docs/DATA_DICTIONARY.md`](docs/DATA_DICTIONARY.md): every data file, its key, time columns and units.

***

## Author

**Praneel Thoom**
[GitHub](https://github.com/praneel-thoom) · [pthoom6@gatech.edu](mailto:pthoom6@gatech.edu)
