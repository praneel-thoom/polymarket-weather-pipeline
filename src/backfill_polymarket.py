"""Fetch Polymarket price history from the v2 prices-history endpoint.

Fine-grained history only reaches back about 90 days, so this script never
overwrites an existing file: older data may no longer be fetchable.

Example:
    python src/backfill_polymarket.py --start 2026-12-21 --end 2026-12-22
"""
import argparse
import json
import os
from datetime import date, datetime, timedelta, timezone

import requests

PRICES_URL = "https://data-api.polymarket.com/v2/prices-history"
MAX_SPAN = timedelta(days=15)
HISTORY_DAYS = 90

DEFAULT_TOKEN_ID = "42720822307141028194547821734867004050436183856119350616784794533947314314892"
DEFAULT_MARKET_ID = "cat5_hurricane_us_2026"


def chunks(start, end):
    """Split [start, end) into windows the API accepts (at most 15 days)."""
    cursor = start
    while cursor < end:
        stop = min(cursor + MAX_SPAN, end)
        yield cursor, stop
        cursor = stop


def fetch_chunk(token_id, start, end, bucket_seconds):
    params = {
        "token_id": token_id,
        "start": int(start.timestamp()),
        "end": int(end.timestamp()),
        "bucket_seconds": bucket_seconds,
    }
    response = requests.get(PRICES_URL, params=params, timeout=30)
    response.raise_for_status()
    payload = response.json()
    if payload.get("pagination", {}).get("has_more"):
        raise RuntimeError(f"Response for {start}..{end} is paginated; shorten the range or add cursor support")
    return payload["data"]


def to_records(points, market_id, token_id):
    """One bronze-shaped record per timestamp, sorted, without repeats."""
    by_ts = {}
    for point in points:
        by_ts[point["timestamp"]] = point
    return [
        {
            "ts": datetime.fromtimestamp(t, tz=timezone.utc).isoformat(),
            "market_id": market_id,
            "token_id": token_id,
            "yes_price": float(by_ts[t]["price"]),
            "resolution_seconds": by_ts[t].get("resolution_seconds"),
        }
        for t in sorted(by_ts)
    ]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD (UTC)")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive, YYYY-MM-DD (UTC)")
    parser.add_argument("--bucket-seconds", type=int, default=600)
    parser.add_argument("--token-id", default=DEFAULT_TOKEN_ID)
    parser.add_argument("--market-id", default=DEFAULT_MARKET_ID)
    parser.add_argument("--out", help="output .jsonl; must not exist")
    args = parser.parse_args(argv)
    if args.end < args.start:
        parser.error("--end is before --start")
    args.out = args.out or (f"data/raw/polymarket_{args.market_id}_{args.start}_{args.end}"
                            f"_{args.bucket_seconds}s.jsonl")
    return args


def main(argv=None):
    args = parse_args(argv)
    if os.path.exists(args.out):
        raise SystemExit(f"Refusing to overwrite existing file: {args.out}")
    start = datetime.combine(args.start, datetime.min.time(), tzinfo=timezone.utc)
    end = datetime.combine(args.end + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc)
    if start < datetime.now(timezone.utc) - timedelta(days=HISTORY_DAYS):
        print(f"WARNING: {args.start} is more than {HISTORY_DAYS} days ago; fine-grained history may be gone")

    points = []
    for lo, hi in chunks(start, end):
        chunk = fetch_chunk(args.token_id, lo, hi, args.bucket_seconds)
        if not chunk:
            print(f"WARNING: no prices for {lo:%Y-%m-%d %H:%M} to {hi:%Y-%m-%d %H:%M}")
        points.extend(p for p in chunk if int(start.timestamp()) <= p["timestamp"] < int(end.timestamp()))

    records = to_records(points, args.market_id, args.token_id)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "x") as handle:
        for record in records:
            handle.write(json.dumps(record) + "\n")
    print(f"Wrote {len(records)} records to {args.out}")
    if records:
        print(f"Range: {records[0]['ts']} to {records[-1]['ts']}")


if __name__ == "__main__":
    main()
