# Polymarket Weather Pipeline

A streaming data pipeline that tests whether Polymarket odds on hurricane landfall lead or lag changes in Gulf Coast weather. Live market data flows from the Polymarket API through Kafka and Spark Structured Streaming into a Delta Lake medallion on S3, is modeled with dbt and DuckDB, and is served through a Streamlit dashboard. Weather is hourly modelled historical conditions from [Open-Meteo](https://open-meteo.com/), fetched in batch.

**[View Live Dashboard](https://thoom-polymarket-weather.streamlit.app)** · Serving a **May 23 to Aug 17 2026 snapshot**. Live AWS streaming is paused.

***

## The Question

Do informed traders on Polymarket price in hurricane developments before or after weather forecasts update?

Prediction markets aggregate what traders believe about an event, while forecast models publish what the physics says. If traders react first, the market carries information the forecasts do not yet show. If they react after, the market is a lagging echo of public data. This project measures which one holds for Cat 5 hurricane US landfall odds across three Gulf Coast cities.

**How it is measured:** market odds and weather conditions are aligned into 30-minute windows, significant price moves (over 5% change) are isolated, and the timing of those moves is compared against changes in modelled weather conditions in Miami, New Orleans, and Houston.

<!-- TODO: add a Key Findings section here with 2 to 4 headline numbers from the dashboard -->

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
        RAW[("data/raw<br/>parquet / jsonl")]
    end

    subgraph S3["3. MESSAGING"]
        K[("Kafka")]
    end

    subgraph S4["4. STREAM PROCESSING"]
        SS["spark_stream.py<br/>Structured Streaming<br/>watermarked joins"]
    end

    subgraph S5["5. DELTA LAKE MEDALLION (S3, local snapshot)"]
        B[("Bronze<br/>raw events, one table per source")]
        S[("Silver<br/>silver_transform.py<br/>price change, wind severity,<br/>pressure anomaly")]
        G[("Gold<br/>gold_transform.py<br/>30 min windows")]
    end

    subgraph S6["6. TRANSFORMATION (dbt + DuckDB, local)"]
        ST["Staging views"]
        MA["Marts"]
    end

    subgraph S7["7. SERVING"]
        DASH["dashboard.py<br/>Streamlit Community Cloud"]
    end

    CLOB ==> PP
    PP ==> K
    K ==> SS
    SS ==> B
    B ==> S
    S ==> G
    S ==> ST
    ST ==> MA
    MA ==> DASH

    PH -.-> BP
    OM -.-> BW
    BP -.-> RAW
    BW -.-> RAW
```

Solid arrows are the live streaming path and dotted arrows are batch fetches. Weather has no live path: it is fetched in batch from the Open-Meteo archive (see [Weather data](#weather-data)). The Bronze loader for backfill files is being rewritten. Data was streamed to Delta Lake on S3 while AWS was live. The transformation layer and dashboard now run against a local snapshot of that data; the snapshot's weather was rebuilt from `data/raw/weather_open_meteo.parquet`.

***

## Data Sources

| Source | What it provides | Cadence |
| - | - | - |
| [Polymarket CLOB API](https://docs.polymarket.com) | Live odds on Cat 5 hurricane US landfall | Every 30 seconds |
| [Open-Meteo](https://open-meteo.com/) archive | Hourly modelled historical conditions for Miami, New Orleans, and Houston: wind speed and gusts (m/s), sea-level pressure, humidity, temperature. Stored in `data/raw/weather_open_meteo.parquet` (May 23 to Aug 17 2026) | Batch, `backfill_weather.py` |
| [Polymarket price history](https://data-api.polymarket.com/v2/prices-history) | Historical odds. Fine-grained history reaches back only about 90 days | Batch, `backfill_polymarket.py` |

***

## Pipeline Layers

| Layer | Contents | Script |
| - | - | - |
| **Bronze** | Raw events from Kafka written to Delta Lake on S3 as-is, one table per source | `spark_stream.py` |
| **Silver** | Cleaned and enriched. Polymarket adds price change, percent change, and direction. Weather adds a wind severity class and pressure anomaly vs standard atmosphere (1013.25 hPa) | `silver_transform.py` |
| **Gold** | Aggregated to 30-minute windows. Significant price moves (over 5% change) isolated. Market odds joined to weather conditions by window across 3 Gulf Coast locations | `gold_transform.py` |

***

## dbt Models

```mermaid
flowchart LR
    subgraph SRC["SOURCES (silver Delta, parquet)"]
        SPM[("silver<br/>polymarket")]
        SWX[("silver<br/>weather")]
    end

    subgraph STG["STAGING (views)"]
        SPE["stg_polymarket_events<br/>price, price change,<br/>percent change, direction"]
        SWF["stg_weather_forecasts<br/>wind speed, pressure, humidity,<br/>precip probability, wind severity,<br/>pressure anomaly"]
    end

    subgraph MARTS["MARTS"]
        LL["mart_lead_lag<br/>30 min windows<br/>market price joined to weather<br/>3 Gulf Coast locations"]
        SA["mart_signal_accuracy<br/>significant moves (over 5%)<br/>by direction and magnitude"]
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
| `stg_polymarket_events` | Staging view | Typed view over silver Polymarket parquet |
| `stg_weather_forecasts` | Staging view | Typed view over silver weather parquet |
| `mart_lead_lag` | Mart | 30-minute windowed join of market prices to weather conditions |
| `mart_signal_accuracy` | Mart | Distribution of significant price moves by direction and magnitude |

***

## Engineering Notes

- **Watermarked joins.** Spark Structured Streaming tolerates late-arriving events while keeping state bounded.
- **Checkpointed recovery.** Streaming checkpoints were stored on S3, so jobs resumed from their last committed offset after a restart.
- **Compaction.** A nightly OPTIMIZE and VACUUM kept the Delta tables from fragmenting into small files.
- **Always-on operation.** While AWS was live, the pollers and Spark jobs ran as supervised services with automatic restart.
- **Backfill path.** The backfill scripts take date arguments and write new files to `data/raw`. They never overwrite an existing file, because fine-grained Polymarket history only reaches back about 90 days. The weather script fails if Open-Meteo reports units other than m/s and hPa.

***

## Weather data

Weather data by [Open-Meteo.com](https://open-meteo.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

**Changes:** we selected the variables and the three cities, renamed the columns, and requested wind in m/s and pressure at mean sea level. Values are otherwise unmodified. These are modelled historical conditions, not forecasts.

**Why the weather source changed.** The original live run (July 17 to August 17 2026) polled Tomorrow.io. Tomorrow.io's terms prohibit redistributing or storing its raw feed, so the repository no longer includes that data and the poller has been removed. All weather from May 23 to August 17 2026 was refetched from the Open-Meteo archive, and the dashboard snapshot was rebuilt from it at hourly resolution. The weather queries in `spark_stream.py` and `silver_transform.py` are inactive, because nothing produces to the `weather_forecasts` topic any more.

***

## Quick Start (Snapshot Mode)

Runs the dashboard from the local snapshot with no AWS, Kafka, or Spark required.

**Requirements:** Python 3.9+

```bash
git clone https://github.com/praneel-thoom/polymarket-weather-pipeline.git
cd polymarket-weather-pipeline
pip install -r requirements.txt
streamlit run src/dashboard.py
```

***

## Full Streaming Setup

**Requirements:** Python 3.9+, Docker, Java 17+, and an AWS account.

| Variable | Purpose |
| - | - |
| `AWS_ACCESS_KEY` | AWS access key for S3 |
| `AWS_SECRET_KEY` | AWS secret key for S3 |
| `AWS_BUCKET` | S3 bucket holding the Delta tables |
| `AWS_REGION` | Bucket region (`us-east-2`) |

```bash
git clone https://github.com/praneel-thoom/polymarket-weather-pipeline.git
cd polymarket-weather-pipeline
pip install -r requirements.txt
docker compose up -d

export AWS_ACCESS_KEY=your_key
export AWS_SECRET_KEY=your_secret
export AWS_BUCKET=your_bucket
export AWS_REGION=us-east-2

# Start the producer
python -u src/poll_polymarket.py >> logs/polymarket.log 2>&1 &

# Start the Spark stream (macOS shown, point JAVA_HOME at your JDK)
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
python src/spark_stream.py
```

**Fetch history** (each script writes a new file and refuses to overwrite an existing one):

```bash
python src/backfill_weather.py --start 2026-05-23 --end 2026-08-17 --out data/raw/weather_open_meteo.parquet
python src/backfill_polymarket.py --start 2026-12-21 --end 2026-12-22   # defaults: Cat 5 market, 10-minute buckets
```

**Run transforms:**

```bash
python src/silver_transform.py
python src/gold_transform.py
cd weather_markets && dbt run
```

***

## Known Limitations

- The dashboard serves a fixed snapshot (May 23 to Aug 17 2026). Live AWS streaming is paused, so new data is not arriving.
- Data from before live polling began comes from historical backfill endpoints, not the live pollers, so it was not captured at the same cadence.
- The analysis centers on one market (Cat 5 hurricane US landfall) and three Gulf Coast cities, so findings are exploratory and should not be generalized to other events or regions.
- Weather is hourly modelled historical conditions from Open-Meteo, not forecasts and not station observations, so it cannot show when a forecast changed.

***

## Project Structure

```
src/
├── poll_polymarket.py       Polymarket CLOB producer
├── spark_stream.py          Spark Structured Streaming job
├── silver_transform.py      Silver layer transforms
├── gold_transform.py        Gold layer aggregations
├── backfill_polymarket.py   Polymarket price history (v2 endpoint) to data/raw
├── backfill_weather.py      Open-Meteo hourly modelled conditions to data/raw
├── quality_checks.py        Duplicate-key and wind-unit checks
└── dashboard.py             Streamlit dashboard

weather_markets/
└── models/
    ├── staging/             Staging views over silver Delta tables
    └── marts/               Lead-lag and signal accuracy marts

docker-compose.yml           Kafka, Zookeeper, MinIO
```

***

## Tech Stack

| Layer | Technology |
| - | - |
| Ingestion | Python producers |
| Messaging | Apache Kafka (Docker Compose) |
| Stream processing | Spark Structured Streaming |
| Storage | Delta Lake medallion (Bronze, Silver, Gold) on AWS S3 |
| Transformation | dbt with DuckDB adapter |
| Dashboard | Streamlit Community Cloud |
| Data sources | Polymarket CLOB and data APIs, Open-Meteo |

***

## Author

**Praneel Thoom**
[GitHub](https://github.com/praneel-thoom) · [pthoom6@gatech.edu](mailto:pthoom6@gatech.edu)
