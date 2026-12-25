# Polymarket Weather Pipeline

Result: no reliable lead. Across 55 NHC outlook rises in 29 storm clusters (2025 and 2026, excluding Isaias, the storm that prompted the question), Polymarket storm markets did not move reliably more in the 24 hours before NHC raised formation odds than at comparable times: +0.013 log-odds against placebo, 95% CI [−0.032, +0.056], p = 0.61. Trading is thin (the median price at the event was 21 hours old), so this test could miss a small or brief lead.

A data pipeline that collects Polymarket odds on hurricane landfall and lines them up with hourly Gulf Coast weather, as groundwork for asking whether the market moves before or after weather information. Live market data flowed from the Polymarket API through Kafka and Spark Structured Streaming into a Delta Lake medallion on S3. A local copy of that history is modelled with dbt and DuckDB and served through a Streamlit dashboard. Weather is hourly modelled historical conditions from [Open-Meteo](https://open-meteo.com/), fetched in batch.

**[View Live Dashboard](https://thoom-polymarket-weather.streamlit.app)** · Covers **May 23 to Aug 17 2026**. Live AWS streaming is paused; live collection now runs on GitHub Actions ([below](#live-collection-github-actions)).

[![Data freshness](https://github.com/praneel-thoom/polymarket-weather-pipeline/actions/workflows/freshness.yml/badge.svg)](https://github.com/praneel-thoom/polymarket-weather-pipeline/actions/workflows/freshness.yml) Red means live data is late or missing; the run page shows which dataset and the 30-minute slot coverage.

***

## The Question

Do informed traders on Polymarket price in hurricane developments before or after weather information changes?

Prediction markets aggregate what traders believe about an event, while weather models describe what the atmosphere is doing. If traders react first, the market carries information the weather data does not yet show. If they react after, the market is a lagging echo of public data.

**Status:** the NHC part is answered above, using the pre-registered method in [`analysis/METHOD.md`](analysis/METHOD.md) and the notebook [`analysis/lead_lag.ipynb`](analysis/lead_lag.ipynb). The weather part is not: the pipeline aligns Cat 5 landfall odds with hourly weather for Miami, New Orleans, and Houston, and isolates price moves of more than 5%, but it does not test whether those moves come before or after weather changes.

***

## Architecture

```mermaid
flowchart LR
    subgraph S1["1. SOURCES"]
        CLOB["Polymarket CLOB API<br/>every 30s"]
        PH["Polymarket<br/>price history"]
        OM["Open-Meteo archive<br/>hourly modelled conditions<br/>Miami, New Orleans, Houston"]
    end

    subgraph S2["2. INGESTION (Python)"]
        PP["poll_polymarket.py"]
        BP["backfill_polymarket.py"]
        BW["backfill_weather.py"]
    end

    subgraph S3["3. MESSAGING"]
        K[("Kafka")]
    end

    subgraph S4["4. STREAM PROCESSING (paused)"]
        SS["spark_stream.py<br/>Structured Streaming<br/>Kafka to Delta"]
    end

    subgraph S5["5. DELTA LAKE MEDALLION (S3, paused)"]
        B[("Bronze<br/>raw Polymarket events")]
        S[("Silver<br/>silver_transform.py<br/>cleaned rows, insert-only MERGE")]
    end

    subgraph S6["6. LOCAL FILES (in the repo)"]
        RAW[("data/raw<br/>bronze Polymarket history,<br/>Open-Meteo weather")]
    end

    subgraph S7["7. TRANSFORMATION (dbt + DuckDB)"]
        ST["Staging views"]
        MA["Marts (gold)<br/>data/marts/*.parquet"]
    end

    subgraph S8["8. SERVING"]
        DASH["dashboard.py<br/>Streamlit Community Cloud"]
    end

    CLOB ==> PP
    PP ==> K
    K ==> SS
    SS ==> B
    B ==> S
    B -. exported copy .-> RAW

    PH -.-> BP
    OM -.-> BW
    BP -.-> RAW
    BW -.-> RAW

    RAW ==> ST
    ST ==> MA
    MA ==> DASH
```

The live path (solid arrows on the left) streamed Polymarket prices into Delta Lake on S3 while AWS was live. The bronze table was exported to `data/raw/bronze_polymarket_events.parquet`, and dbt builds the marts from that file and the Open-Meteo weather file. The dashboard reads the marts. Weather has no live path (see [Weather data](#weather-data)). There is no loader yet that writes backfill files into bronze.

***

## Data Sources

| Source | What it provides | Cadence |
| - | - | - |
| [Polymarket CLOB API](https://docs.polymarket.com) | Live midpoint odds on Cat 5 hurricane US landfall | Every 30 seconds while live |
| [Polymarket price history](https://data-api.polymarket.com/v2/prices-history) | Historical odds. Fine-grained history reaches back only about 90 days | Batch, `backfill_polymarket.py` |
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

- **Where it goes.** Monthly [GitHub Release](https://github.com/praneel-thoom/polymarket-weather-pipeline/releases) assets in this repo (`live-YYYY-MM`, one parquet file per dataset), never git commits, so cloning the repo does not grow with the data. There is no retention limit. At today's 5 tracked markets a month is about 108,000 order-book rows and 7,200 quote rows; the file size will be stated once a month of real data exists.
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

    DASH["Streamlit dashboard"]

    SPM ==> SPE
    SWX ==> SWF
    SPE ==> LL
    SWF ==> LL
    SPE ==> SA
    LL ==> DASH
    SA ==> DASH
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
- **Small files and checkpoint growth.** The live run committed every 30 to 60 seconds, about 45,000 commits per Polymarket table in 16 days, and every tenth commit wrote a checkpoint listing every live file. In the backup, the bronze Polymarket table holds 0.11 GB of data but 10.25 GB of checkpoints (4,471 of them), and about 98% of the 19 GB backup is checkpoints. Both streams now use a 10-minute trigger and Delta auto-compaction (`src/delta_settings.py`).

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

**Why the weather source changed.** The original live run (July 17 to August 17 2026) polled Tomorrow.io. Tomorrow.io's terms prohibit redistributing or storing its raw feed, so the repository no longer includes that data, and the poller and the streaming weather queries have been removed. All weather from May 23 to August 17 2026 was refetched from the Open-Meteo archive, and the dashboard uses it through the dbt marts at hourly resolution.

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

Kafka and Spark are kept for learning. About 3,300 messages a day do not need them, and live collection runs as the batch GitHub Actions job above. The order-book websocket that would give them real work needs an always-on host, so it is not built.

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

- The marts and dashboard cover May 23 to Aug 17 2026. New live data goes to release assets (see [Live collection](#live-collection-github-actions)) and is not yet modelled into the marts.
- There is no market data from July 18 to August 1, when the pipeline was down.
- Prices before July 17 come from an hourly historical backfill, not the 30-second live poller.
- A price change is left empty when the previous price is more than 65 minutes old. The limit is 65 rather than 60 minutes because backfill prices arrive roughly hourly, a few seconds either side, and a strict hour would drop genuine hour-to-hour changes.
- The moves over 5% mix two kinds of change: hourly changes from the backfill before July 17, and 30-second changes from the live poller after it. A move over an hour and a move over 30 seconds are not comparable, so the counts by period should not be read as a change in market behaviour.
- One market (Cat 5 hurricane US landfall) and three Gulf Coast cities, so any findings would be exploratory.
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
└── dashboard.py             Streamlit dashboard (reads data/marts)

weather_markets/             dbt project (profiles.yml included)
├── models/staging/          Staging views over data/raw
├── models/marts/            Lead-lag and signal accuracy marts
├── models/live/             Live sources for dbt source freshness
├── macros/window_epoch.sql  Floors timestamps to window starts
└── tests/                   Generic and singular dbt tests

data/
├── raw/                     Bronze Polymarket history, Open-Meteo weather
├── marts/                   Mart parquet files read by the dashboard
├── sample/                  Small Polymarket samples with their real defects
└── reference/               Markets, 30-minute prices, NHC outlooks and advisories

tests/                       pytest tests and fixtures
scripts/                     Sample and export scripts, mart comparison, small-files simulation
docs/                        Small-files simulation results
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
| Data sources | Polymarket CLOB and data APIs, Open-Meteo |

***

## Author

**Praneel Thoom**
[GitHub](https://github.com/praneel-thoom) · [pthoom6@gatech.edu](mailto:pthoom6@gatech.edu)
