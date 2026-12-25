"""Collect live Polymarket and Open-Meteo data into monthly GitHub Release assets.

    python src/live_collect.py markets             # every 30 minutes: markets, books, quotes, trade counts, runs
    python src/live_collect.py weather             # daily: the last 3 complete days of weather
    ... --dry-run --out-dir data/live/dry          # fetch and write locally, publish nothing
    ... --store local:data/live/store              # publish to a local folder instead of GitHub

Every row has the time the information describes and the time we fetched it (ingested_utc).
Individual trades are never stored: only counts and volume per market per 30-minute window.
Weather data by Open-Meteo.com (https://open-meteo.com/), CC BY 4.0.
"""
import argparse
import json
import os
import sys
import tempfile
import time
from datetime import timedelta

import pandas as pd
import requests

import backfill_weather as bw
import live_store as ls
from live_rules import is_tracked

HEADERS = {"User-Agent": "weather-markets-research"}
SEARCH_URL = "https://gamma-api.polymarket.com/public-search"
BOOK_URL = "https://clob.polymarket.com/book"
TRADES_URL = "https://data-api.polymarket.com/v2/trades"
QUERIES = ["hurricane", "tropical storm", "named storms", "landfall", "Category 4", "Category 5"]
SLOT = pd.Timedelta(minutes=30)
BOOK_LEVELS = 10
DEPTH_CENTS = 0.05
TRADE_SETTLE = pd.Timedelta(minutes=10)     # only count windows that closed at least 10 minutes ago
TRADE_LOOKBACK = pd.Timedelta(hours=24)     # how far back a run fills windows that earlier runs missed
WEATHER_DAYS = 3


def get(url, params, retries=3, pause=5):
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, params=params, headers=HEADERS, timeout=30)
            response.raise_for_status()
            return response.json()
        except requests.RequestException:
            if attempt == retries:
                raise
            time.sleep(pause * attempt)


def floor_slot(ts):
    return pd.Timestamp(ts).floor("30min")


# ----------------------------------------------------------------------------- markets

def discover(search=None):
    """Open Atlantic storm markets with a YES token, one row per condition id."""
    search = search or (lambda q: get(SEARCH_URL, {"q": q, "limit_per_type": 50, "events_status": "active"}))
    found = {}
    for query in QUERIES:
        for event in search(query).get("events") or []:
            for m in event.get("markets", []):
                outcomes = json.loads(m.get("outcomes") or "[]")
                tokens = json.loads(m.get("clobTokenIds") or "[]")
                if m.get("closed") or outcomes[:1] != ["Yes"] or not tokens or not is_tracked(m.get("question")):
                    continue
                found[m["conditionId"]] = {"condition_id": m["conditionId"], "question": m["question"],
                                           "yes_token": tokens[0], "start_utc": m.get("startDate"),
                                           "end_utc": m.get("endDate")}
    return list(found.values())


def markets_frame(markets, now):
    df = pd.DataFrame(markets, columns=["condition_id", "question", "yes_token", "start_utc", "end_utc"])
    df["first_seen_utc"] = now
    df["last_seen_utc"] = now
    df["seen_month"] = now.strftime("%Y-%m")
    return df


# ----------------------------------------------------------------------------- books and quotes

def parse_book(book, condition_id, slot, now):
    """Top levels of each side (best first) and one quote row."""
    def side(levels, best_first_desc):
        rows = sorted(((float(x["price"]), float(x["size"])) for x in levels), reverse=best_first_desc)
        return rows[:BOOK_LEVELS], rows

    bids, all_bids = side(book.get("bids", []), True)
    asks, all_asks = side(book.get("asks", []), False)
    book_ts = pd.to_datetime(int(book["timestamp"]), unit="ms", utc=True) if book.get("timestamp") else pd.NaT
    token = book.get("asset_id")
    level_rows = [{"slot_utc": slot, "condition_id": condition_id, "token_id": token, "side": s, "level": i + 1,
                   "price": p, "size": q, "book_ts_utc": book_ts, "ingested_utc": now}
                  for s, levels in (("bid", bids), ("ask", asks)) for i, (p, q) in enumerate(levels)]
    best_bid = all_bids[0][0] if all_bids else float("nan")
    best_ask = all_asks[0][0] if all_asks else float("nan")
    mid = (best_bid + best_ask) / 2 if all_bids and all_asks else float("nan")
    quote = {"slot_utc": slot, "condition_id": condition_id, "token_id": token, "best_bid": best_bid,
             "best_ask": best_ask, "mid": mid, "spread": best_ask - best_bid,
             "bid_depth_5c": sum(q for p, q in all_bids if mid == mid and p >= mid - DEPTH_CENTS),
             "ask_depth_5c": sum(q for p, q in all_asks if mid == mid and p <= mid + DEPTH_CENTS),
             "last_trade_price": float(book["last_trade_price"]) if book.get("last_trade_price") else float("nan"),
             "book_ts_utc": book_ts, "ingested_utc": now}
    return level_rows, quote


# ----------------------------------------------------------------------------- trade counts

def closed_windows(now, last_end=None):
    """30-minute windows [start, end) that closed at least TRADE_SETTLE ago and are not yet stored."""
    last_closed = floor_slot(now - TRADE_SETTLE)
    first_start = max(last_end, last_closed - TRADE_LOOKBACK) if last_end is not None else last_closed - SLOT
    starts = pd.date_range(first_start, last_closed - SLOT, freq="30min")
    return [(s, s + SLOT) for s in starts]


def fetch_trade_times(condition_id, since, fetch=None):
    """(timestamp, size) of trades at or after `since`. Nothing else from each trade is kept."""
    fetch = fetch or (lambda params: get(TRADES_URL, params))
    since_s = int(since.timestamp())
    out, cursor = [], None
    for _ in range(200):
        params = {"condition": condition_id, "limit": 1000}
        if cursor:
            params["cursor"] = cursor
        page = fetch(params)
        rows = [(int(t["timestamp"]), float(t["size"])) for t in page["data"]]
        out += [r for r in rows if r[0] >= since_s]
        if not rows or min(r[0] for r in rows) < since_s or not page.get("pagination", {}).get("has_more"):
            return out
        cursor = page["pagination"]["next_cursor"]
    raise RuntimeError(f"{condition_id}: too many trade pages")


def count_trades(condition_id, trades, windows, now):
    rows = []
    for start, end in windows:
        lo, hi = int(start.timestamp()), int(end.timestamp())
        inside = [size for t, size in trades if lo <= t < hi]
        rows.append({"condition_id": condition_id, "window_start_utc": start, "window_end_utc": end,
                     "n_trades": len(inside), "volume": float(sum(inside)), "ingested_utc": now})
    return rows


# ----------------------------------------------------------------------------- weather

def weather_frame(today, now, fetch=bw.fetch_hourly):
    """Hourly weather for the last WEATHER_DAYS complete UTC days.

    Hours with any missing value are dropped, so a later run can store them complete (rows are keep-first).
    """
    start, end = today - timedelta(days=WEATHER_DAYS), today - timedelta(days=1)
    frames = []
    for location_id, c in bw.LOCATIONS.items():
        frames.append(bw.to_frame(fetch(c["lat"], c["lon"], start.isoformat(), end.isoformat()), location_id, now))
    df = pd.concat(frames, ignore_index=True)
    value_cols = [col for col, _ in bw.VARIABLES.values()]
    df = df.dropna(subset=value_cols, how="any").rename(columns={"fetched_at": "ingested_utc"})
    bw.warn_if_wind_suspect(df)
    return df


# ----------------------------------------------------------------------------- runs

def run_markets(store, run_id, attempt, now, fetch_book=None, search=None, fetch_trades=None):
    fetch_book = fetch_book or (lambda token: get(BOOK_URL, {"token_id": token}))
    slot = floor_slot(now)
    markets = discover(search)
    levels, quotes, counts, errors = [], [], [], []
    last_end = None
    if store is not None:
        prev_month = (now.replace(day=1) - pd.Timedelta(days=1)).strftime("%Y-%m")
        with tempfile.TemporaryDirectory() as tmp:
            parts = [ls.read_latest(store, "trade_counts", month, tmp)[0]
                     for month in (prev_month, now.strftime("%Y-%m"))]
        parts = [p for p in parts if p is not None]
        tc = pd.concat(parts, ignore_index=True) if parts else None
        if tc is not None and len(tc):
            last_end = tc.groupby("condition_id")["window_end_utc"].max().to_dict()
    for m in markets:
        try:
            lv, q = parse_book(fetch_book(m["yes_token"]), m["condition_id"], slot, now)
            levels += lv
            quotes.append(q)
        except Exception as error:  # one market failing must not stop the others
            errors.append(f"book {m['condition_id']}: {error}")
        try:
            windows = closed_windows(now, (last_end or {}).get(m["condition_id"]))
            if windows:
                trades = fetch_trade_times(m["condition_id"], windows[0][0], fetch_trades)
                counts += count_trades(m["condition_id"], trades, windows, now)
        except Exception as error:
            errors.append(f"trades {m['condition_id']}: {error}")
    frames = {
        "markets": markets_frame(markets, now),
        "books": pd.DataFrame(levels),
        "quotes": pd.DataFrame(quotes),
        "trade_counts": pd.DataFrame(counts),
    }
    frames["runs"] = pd.DataFrame([{
        "slot_utc": slot, "run_id": str(run_id), "attempt": int(attempt), "started_utc": now,
        "finished_utc": pd.Timestamp.now(tz="UTC"), "n_markets": len(markets), "n_books": len(quotes),
        "n_trade_windows": len(counts), "n_errors": len(errors), "ingested_utc": now}])
    return frames, errors


def save_local(frames, out_dir):
    out = ls.check_out_dir(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    for name, df in frames.items():
        df.to_parquet(out / f"{name}.parquet", index=False)
    return out


def make_store(spec):
    if spec.startswith("local:"):
        return ls.LocalStore(ls.check_out_dir(spec[len("local:"):]))
    if spec == "github":
        return ls.GitHubStore()
    raise SystemExit(f"unknown store {spec!r}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("job", choices=["markets", "weather"])
    parser.add_argument("--store", default="github", help="github (default) or local:<folder>")
    parser.add_argument("--dry-run", action="store_true", help="fetch and write --out-dir only; publish nothing")
    parser.add_argument("--out-dir", default="data/live/dry")
    args = parser.parse_args(argv)
    now = pd.Timestamp.now(tz="UTC").floor("s")
    run_id = os.environ.get("GITHUB_RUN_ID", now.strftime("%Y%m%d%H%M%S"))
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    store = None if args.dry_run else make_store(args.store)

    if args.job == "markets":
        frames, errors = run_markets(store, run_id, attempt, now)
    else:
        frames, errors = {"weather": weather_frame(now.date(), now)}, []

    for name, df in frames.items():
        print(f"{name}: {len(df)} rows")
    for error in errors:
        print(f"ERROR {error}", file=sys.stderr)
    if args.dry_run:
        print(f"dry run: wrote {save_local(frames, args.out_dir)}, published nothing")
    else:
        order = ["markets", "books", "quotes", "trade_counts", "weather", "runs"]  # runs last: a slot counts
        for name in [n for n in order if n in frames]:                         # only once its data is stored
            for month, (old, new, uploaded) in ls.publish(store, name, frames[name], run_id, attempt).items():
                print(f"published {name} {month}: {old} -> {new} rows" + ("" if uploaded else " (unchanged)"))
    if args.job == "markets" and frames["runs"]["n_markets"].iloc[0] == 0:
        raise SystemExit("no Atlantic storm market found: check the search or live_rules.py")
    if errors and not frames.get("quotes", pd.DataFrame()).shape[0] and args.job == "markets":
        raise SystemExit("every book request failed")


if __name__ == "__main__":
    main()
