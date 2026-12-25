"""Write docs/DATA_DICTIONARY.md from the committed data files.

Descriptions are written here by hand; row counts, columns, types and date ranges are read from the files,
so the dictionary cannot drift from the data (tests/test_data_dictionary.py regenerates it and compares).

    .venv/bin/python scripts/make_data_dictionary.py
"""
import json
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))
import lead_lag  # noqa: E402

OUT = REPO / "docs" / "DATA_DICTIONARY.md"

# Meaning of a column wherever it appears. Units are in the name or stated here.
COLUMNS = {
    "condition_id": "Polymarket market id (hex) used by the CLOB and data APIs",
    "market_id": "Polymarket market id (numeric Gamma id; in bronze, a label such as `cat5_hurricane_us_2026`)",
    "token_id": "CLOB token id of the YES outcome",
    "yes_token": "CLOB token id of the YES outcome",
    "question": "Market question as Polymarket words it",
    "event": "Polymarket event (group of markets) the market belongs to",
    "start": "Market start time (UTC, ISO text)",
    "end": "Market end time (UTC, ISO text)",
    "closed": "Market closed when the list was fetched",
    "outcome_prices": "YES/NO prices when the list was fetched (JSON text)",
    "volume": "Total traded volume in USDC when the list was fetched",
    "ts": "Time of the price (UTC)",
    "timestamp": "Time of the price or trade, Unix seconds (UTC)",
    "event_time": "Time the row describes (UTC)",
    "price": "YES price, 0 to 1",
    "yes_price": "YES price, 0 to 1",
    "prev_price": "Previous YES price for the same market",
    "price_change": "yes_price minus prev_price",
    "price_change_pct": "Percent change from prev_price",
    "price_direction": "up, down or flat",
    "location_id": "City: miami, new_orleans or houston",
    "latitude": "Degrees north",
    "longitude": "Degrees east",
    "wind_speed_ms": "10 m wind speed, m/s (Open-Meteo modelled)",
    "wind_gust_ms": "10 m wind gust, m/s",
    "pressure_msl_hpa": "Mean sea-level pressure, hPa",
    "relative_humidity_pct": "2 m relative humidity, %",
    "temperature_c": "2 m temperature, °C",
    "source": "Where the row came from",
    "fetched_at": "When the row was fetched (UTC)",
    "ingested_utc": "When the row was fetched (UTC)",
    "window_ts": "Start of the hourly window, epoch seconds (floored)",
    "window_start": "Start of the hourly window (UTC)",
    "avg_yes_price": "Mean YES price in the window",
    "avg_price_change_pct": "Mean percent price change in the window",
    "tick_count": "Price rows in the window",
    "weather_rows": "Weather rows joined to the window",
    "move_count": "Price moves over 5%",
    "avg_abs_change_pct": "Mean absolute percent change of those moves",
    "max_abs_change_pct": "Largest absolute percent change",
    "min_price_observed": "Lowest YES price",
    "max_price_observed": "Highest YES price",
    "issued_utc": "Outlook time as listed (synoptic hour; never use for lead/lag, see CLAUDE.md)",
    "max_7day_formation_pct": "Highest 7-day formation chance in the outlook, %",
    "systems": "Systems in the outlook",
    "scope": "`season`, or the storm id (e.g. AL092026) a market is about",
    "include": "Market used in the Phase 4 study",
    "direction": "+1 if YES means more or stronger storms, −1 if fewer or weaker, 0 if ambiguous",
    "reason": "Why the market was included or excluded",
    "kind": "Event type: outlook_rise, first_advisory or strengthen",
    "t0": "Event time, Unix seconds (UTC), from the bulletin's WMO header",
    "time": "Event time (UTC)",
    "cluster": "Storm cluster (storm id, or `none-YYYYMMDD` for rises with no storm)",
    "year": "Season",
    "category": "Saffir-Simpson category reached (strengthen events)",
    "isaias": "Event belongs to Isaias or its exclusion window",
    "n_markets": "Markets used for the event (eligible markets, METHOD.md)",
    "in_test": "Event used in the tests (not Isaias)",
    "pre_logodds": "Signed log-odds change over the 24 hours before the event",
    "post_logodds": "Signed log-odds change over the 24 hours after the event",
    "events": "Events in the cluster",
    "first_event": "Time of the cluster's first event",
    "real": "Mean signed log-odds change of the real events",
    "expected_placebo": "Mean of the matched placebo times (METHOD.md amendment 1)",
    "difference": "real minus expected_placebo",
    "cluster_left_out": "Storm cluster dropped",
    "estimate_without": "Primary estimate without that cluster",
    "pool": "Placebo pool",
    "times": "Times in the pool",
    "quantile": "Quantile of the placebo distribution",
    "placebo_statistic": "Placebo statistic at that quantile",
    "hour": "Hours from the event",
    "real_ci_low": "95% CI low of `real` over storm clusters",
    "real_ci_high": "95% CI high of `real` over storm clusters",
    "analysis": "PRIMARY, or the secondary analysis id in METHOD.md (S1…, A2)",
    "side": "pre (24 h before the event) or post (after); not trade side",
    "window_h": "Window length in hours",
    "measure": "logodds, abs_logodds or cents",
    "placebo": "outlook_times or uniform",
    "estimate": "Mean over clusters of real minus expected placebo",
    "ci_low": "95% CI low, 10,000 cluster bootstrap resamples",
    "ci_high": "95% CI high",
    "p_value": "Two-sided p from 5,000 placebo draws",
    "real_stat": "Real statistic",
    "expected_stat": "Expected placebo statistic",
    "draws_mean": "Mean of the placebo draws",
    "n_events": "Events in the analysis",
    "n_clusters": "Storm clusters in the analysis",
    "note": "Note",
    "pairs": "Event-market pairs",
    "median_age_pre_h": "Median age of the last trade price 24 h before the event, hours",
    "median_age_t0_h": "Median age of the last trade price at the event, hours",
    "median_age_post_h": "Median age of the last trade price 24 h after the event, hours",
    "share_no_trade_in_window": "Share of event-market pairs with no trade in the 48-hour window",
}

FILES = [
    ("data/raw/bronze_polymarket_events.parquet", "event_time",
     "Full Polymarket bronze history of the Cat 5 US landfall market, exported from the Delta table "
     "(hourly backfill before Jul 17, 30-second live poller after; no rows Jul 18 to Aug 1).",
     "Polymarket CLOB API and v2 prices-history", "event_time, market_id"),
    ("data/raw/weather_open_meteo.parquet", "event_time",
     "Hourly modelled historical conditions for three Gulf Coast cities. Not forecasts.",
     "Open-Meteo archive (CC BY 4.0), `src/backfill_weather.py`", "location_id, event_time"),
    ("data/reference/markets.csv", None, "2026 Atlantic storm markets.", "Polymarket Gamma API", "condition_id"),
    ("data/reference/markets_2025.csv", None, "2025 Atlantic storm markets.",
     "Polymarket Gamma API, `src/find_storm_markets.py`", "condition_id"),
    ("data/reference/prices_30min.parquet", "ts", "Half-hourly YES prices of 2026 storm markets.",
     "Polymarket v2 prices-history", "condition_id, ts"),
    ("data/reference/nhc_outlooks_2026.csv", None,
     "2026 tropical weather outlooks, one row per outlook. Times are synoptic hours, not issue times: "
     "not used for lead/lag.", "NHC", "issued_utc"),
    ("data/sample/bronze_polymarket_events.parquet", "event_time",
     "Small bronze sample that keeps its real defects (see `data/sample/manifest.json`).",
     "Delta backup, `scripts/make_sample.py`", "none (defects kept)"),
    ("data/sample/silver_polymarket_events.parquet", "event_time",
     "Small silver sample that keeps its real defects (see `data/sample/manifest.json`).",
     "Delta backup, `scripts/make_sample.py`", "event_time, market_id (duplicates kept)"),
    ("data/marts/mart_lead_lag.parquet", "window_start",
     "Hourly windows: Cat 5 market price joined to weather per city. Built by `make build`.",
     "dbt, `weather_markets/models/marts`", "window_ts, market_id, location_id"),
    ("data/marts/mart_signal_accuracy.parquet", None, "Price moves over 5% by direction. Built by `make build`.",
     "dbt, `weather_markets/models/marts`", "market_id, price_direction"),
    ("analysis/market_rules.csv", None, "Which markets the Phase 4 study uses, and their direction (frozen).",
     "`scripts/make_market_rules.py`", "condition_id"),
    ("analysis/results/summary.csv", None, "Primary and secondary Phase 4 results (frozen).",
     "`src/lead_lag.py`", "analysis, side"),
    ("analysis/results/events.csv", "time", "Every NHC event with its storm cluster and market count (frozen).",
     "`src/lead_lag.py`", "kind, t0"),
    ("analysis/results/clusters_primary.csv", None, "Primary analysis by storm cluster (frozen).",
     "`src/lead_lag.py`", "cluster"),
    ("analysis/results/paths.csv", None, "Mean price path from −24 to +24 hours by event type (frozen).",
     "`src/lead_lag.py`", "kind, hour"),
    ("analysis/results/staleness.csv", None, "How old prices were around events (frozen).",
     "`src/lead_lag.py`", "kind"),
    ("analysis/results/leave_one_out.csv", None, "Primary estimate with each cluster left out (frozen).",
     "`src/lead_lag.py`", "cluster_left_out"),
    ("analysis/results/isaias.csv", "time", "Isaias events, shown as an example only (frozen).",
     "`src/lead_lag.py`", "kind, t0"),
    ("analysis/results/placebo_pool_sizes.csv", None, "Size of each placebo pool (frozen).",
     "`src/lead_lag.py`", "pool"),
    ("analysis/results/primary_placebo_quantiles.csv", None, "Quantiles of the primary placebo draws (frozen).",
     "`src/lead_lag.py`", "quantile"),
]

NHC = [("data/reference/nhc_raw_2025.json", 2025), ("data/reference/nhc_raw_2026.json", 2026)]

# Release assets, not in git: columns as written by src/live_collect.py (checked in tests/test_data_dictionary.py).
LIVE = {
    "runs": ["slot_utc", "run_id", "attempt", "started_utc", "finished_utc", "n_markets", "n_books",
             "n_trade_windows", "n_errors", "ingested_utc"],
    "markets": ["condition_id", "question", "yes_token", "start_utc", "end_utc", "first_seen_utc", "last_seen_utc",
                "seen_month"],
    "books": ["slot_utc", "condition_id", "token_id", "side", "level", "price", "size", "book_ts_utc",
              "ingested_utc"],
    "quotes": ["slot_utc", "condition_id", "token_id", "best_bid", "best_ask", "mid", "spread", "bid_depth_5c",
               "ask_depth_5c", "last_trade_price", "book_ts_utc", "ingested_utc"],
    "trade_counts": ["condition_id", "window_start_utc", "window_end_utc", "n_trades", "volume", "ingested_utc"],
    "weather": ["event_time", "location_id", "latitude", "longitude", "wind_speed_ms", "wind_gust_ms",
                "pressure_msl_hpa", "relative_humidity_pct", "temperature_c", "source", "ingested_utc"],
}
LIVE_NOTES = {
    "runs": "One row per 30-minute slot that ran. A slot counts as captured only if n_books > 0.",
    "markets": "Open Atlantic storm markets found by search, filtered by `src/live_rules.py`.",
    "books": "Top 10 levels of each side of the YES order book; level 1 is the best price. side is bid or ask.",
    "quotes": "Best bid and ask, mid, spread, and depth (shares) within 5 cents of the mid.",
    "trade_counts": "Trades and volume per closed 30-minute window. No individual trades or trader fields.",
    "weather": "Open-Meteo hourly modelled historical conditions, last 3 complete days, complete hours only.",
}
TRADES_SCHEMA = ["condition_id", "token_id", "timestamp", "side", "outcome", "outcome_index", "price", "size", "ts",
                 "yes_price", "fetched_utc"]


def time_range(series):
    s = pd.to_datetime(series, utc=True)
    return f"{s.min():%Y-%m-%d %H:%M} to {s.max():%Y-%m-%d %H:%M} UTC"


def column_table(frame):
    lines = ["| Column | Type | Meaning |", "| - | - | - |"]
    for col, dtype in frame.dtypes.astype(str).items():
        lines.append(f"| `{col}` | {dtype} | {COLUMNS.get(col, '')} |")
    return lines


def section_file(path, time_col, what, source, key):
    file = REPO / path
    frame = pd.read_parquet(file) if path.endswith(".parquet") else pd.read_csv(file)
    out = [f"### `{path}`", "", what, "", f"- **Source:** {source}", f"- **Key:** {key}",
           f"- **Rows:** {len(frame):,}"]
    if time_col:
        out.append(f"- **Time range (`{time_col}`):** {time_range(frame[time_col])}")
    return out + [""] + column_table(frame) + [""]


def section_nhc(path, year):
    raw = json.loads((REPO / path).read_text())
    outlooks, advisories = lead_lag.load_nhc(REPO / path)
    counts = ", ".join(f"{k} {len(v)}" for k, v in raw["products"].items()) if "products" in raw else \
        ", ".join(f"{k} (one text blob)" for k in raw)
    storms = len({a["storm_id"] for a in advisories})
    o = pd.to_datetime([t for t, _ in outlooks], unit="s", utc=True)
    a = pd.to_datetime([x["t"] for x in advisories], unit="s", utc=True)
    return [f"### `{path}`", "",
            f"Raw text of the {year} NHC Atlantic outlooks (TWOAT) and public advisories (TCPAT1–5). "
            "Issue times are parsed from each bulletin's WMO header by `src/nhc_text.py`.", "",
            "- **Source:** Iowa State IEM AFOS archive, `src/backfill_nhc.py`",
            f"- **Products:** {counts}",
            f"- **Parsed:** {len(outlooks):,} outlooks ({o.min():%Y-%m-%d} to {o.max():%Y-%m-%d}), "
            f"{len(advisories):,} advisories for {storms} storms ({a.min():%Y-%m-%d} to {a.max():%Y-%m-%d})", ""]


def build():
    lines = ["# Data dictionary", "",
             "Generated by `scripts/make_data_dictionary.py` from the committed files; do not edit by hand. "
             "All times are UTC. Every row that describes a moment carries that time; fetch times are "
             "`fetched_at`, `fetched_utc` or `ingested_utc`.", "",
             "## Committed files", ""]
    for spec in FILES:
        lines += section_file(*spec)
    for path, year in NHC:
        lines += section_nhc(path, year)
    lines += ["### `data/sample/manifest.json`", "",
              "Defect counts and filters of the two sample files (rebuild with `scripts/make_sample.py`).", "",
              "## Not committed", "",
              "### `data/reference/trades.parquet` (gitignored)", "",
              "Individual 2025–2026 trades used by Phase 4. Never committed; only aggregated results are. "
              "Rebuild with `src/backfill_trades.py`. It holds no wallet, name or transaction hash.", "",
              "Columns: " + ", ".join(f"`{c}`" for c in TRADES_SCHEMA) + ". `side` is BUY or SELL; "
              "`yes_price` is the trade price expressed for the YES outcome.", "",
              "### Live release assets (GitHub Releases `live-YYYY-MM`)", "",
              "Written by `src/live_collect.py` through `src/live_store.py`; never committed. Keys are in "
              "`live_store.DATASETS`; reruns keep the first row per key.", ""]
    from live_store import DATASETS
    for name, cols in LIVE.items():
        key, time_col = DATASETS[name]
        lines += [f"#### `{name}`", "", LIVE_NOTES[name], "", f"- **Key:** {', '.join(key)}",
                  f"- **Time:** `{time_col}`", "- **Columns:** " + ", ".join(f"`{c}`" for c in cols), ""]
    return "\n".join(lines).rstrip() + "\n"


def main():
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(build())
    print(f"wrote {OUT.relative_to(REPO)}")


if __name__ == "__main__":
    main()
