"""Fetch Polymarket trades for a list of markets from the v2 trades endpoint.

Trades reach further back than the 90-day price history, so they cover 2025 storms.
The API returns wallet addresses, names, bios, profile pictures and transaction hashes.
Only the fields in KEEP are stored: nothing that identifies a trader.

The output is gitignored (data/reference/trades.parquet). Never overwrites.

Example:
    python src/backfill_trades.py --markets data/reference/markets.csv data/reference/markets_2025.csv \\
        --out data/reference/trades.parquet
"""
import argparse
import csv
import os
import time
from datetime import datetime, timezone

import pandas as pd
import requests

TRADES_URL = "https://data-api.polymarket.com/v2/trades"
HEADERS = {"User-Agent": "weather-markets-research"}
PAGE_SIZE = 1000
MAX_PAGES = 500
KEEP = ["condition_id", "token_id", "timestamp", "side", "outcome", "outcome_index", "price", "size"]


def fetch_market(condition_id, pause=0.2):
    """Every trade of one market, following the cursor until has_more is false."""
    trades, cursor = [], None
    for _ in range(MAX_PAGES):
        params = {"condition": condition_id, "limit": PAGE_SIZE}
        if cursor:
            params["cursor"] = cursor
        response = requests.get(TRADES_URL, params=params, headers=HEADERS, timeout=60)
        response.raise_for_status()
        payload = response.json()
        trades.extend({k: t.get(k) for k in KEEP} for t in payload["data"])
        page = payload.get("pagination") or {}
        if not page.get("has_more"):
            return trades
        cursor = page["next_cursor"]
        time.sleep(pause)
    raise RuntimeError(f"{condition_id}: more than {MAX_PAGES} pages")


def to_frame(trades, fetched_utc):
    """Trades with a UTC time, the YES-equivalent price, and when they were fetched."""
    df = pd.DataFrame(trades, columns=KEEP)
    df["ts"] = pd.to_datetime(df["timestamp"], unit="s", utc=True)
    df["yes_price"] = df["price"].where(df["outcome"] == "Yes", 1 - df["price"])
    df["fetched_utc"] = pd.Timestamp(fetched_utc)
    return df.sort_values(["condition_id", "timestamp"], kind="stable").reset_index(drop=True)


def read_condition_ids(paths):
    ids = []
    for path in paths:
        with open(path, newline="") as handle:
            ids += [row["condition_id"] for row in csv.DictReader(handle) if row.get("condition_id")]
    return list(dict.fromkeys(ids))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--markets", nargs="+", required=True, help="CSV files with a condition_id column")
    parser.add_argument("--out", required=True, help="output .parquet; must not exist")
    args = parser.parse_args(argv)
    if os.path.exists(args.out):
        raise SystemExit(f"Refusing to overwrite existing file: {args.out}")
    fetched = datetime.now(timezone.utc)
    trades = []
    for cid in read_condition_ids(args.markets):
        trades += fetch_market(cid)
    df = to_frame(trades, fetched)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    tmp = args.out + ".tmp"
    df.to_parquet(tmp, index=False)
    os.link(tmp, args.out)  # fails if out appeared meanwhile; never overwrites
    os.remove(tmp)
    print(f"Wrote {len(df)} trades for {df['condition_id'].nunique()} markets to {args.out}")


if __name__ == "__main__":
    main()
