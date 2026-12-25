"""List closed Polymarket storm markets for a season, in the same columns as data/reference/markets.csv.

Keyword search can miss markets and can include unrelated ones (sports teams called Hurricanes,
people named Melissa). The output is a candidate list: analysis/market_rules.csv decides which
markets the analysis uses. Never overwrites.

Example:
    python src/find_storm_markets.py --season 2025 --out data/reference/markets_2025.csv
"""
import argparse
import csv
import json
import os
import re

import requests

SEARCH_URL = "https://gamma-api.polymarket.com/public-search"
HEADERS = {"User-Agent": "weather-markets-research"}
QUERIES = ["hurricane", "tropical storm", "named storms", "Category 4", "Category 5", "landfall",
           "Andrea", "Barry", "Chantal", "Dexter", "Erin", "Fernand", "Gabrielle", "Humberto", "Imelda",
           "Jerry", "Karen", "Lorenzo", "Melissa"]
STORM_WORDS = re.compile(r"hurricane|tropical storm|named storm|category \d|cat \d|landfall", re.I)
NOT_STORMS = re.compile(r"golden hurricane|spread:|o/u|vs\.", re.I)
COLUMNS = ["event", "question", "market_id", "condition_id", "yes_token", "start", "end", "closed",
           "outcome_prices", "volume"]


def search(query, pages=3):
    for page in range(1, pages + 1):
        params = {"q": query, "limit_per_type": 50, "events_status": "closed", "page": page}
        response = requests.get(SEARCH_URL, params=params, headers=HEADERS, timeout=30)
        response.raise_for_status()
        events = response.json().get("events") or []
        if not events:
            return
        yield from events


def to_rows(events, season):
    """Storm markets whose start date falls in `season`, one row per condition id."""
    rows = {}
    for event in events:
        for m in event.get("markets", []):
            question = m.get("question") or ""
            start = m.get("startDate") or ""
            if not start.startswith(str(season)) or not STORM_WORDS.search(question) or NOT_STORMS.search(question):
                continue
            outcomes = json.loads(m.get("outcomes") or "[]")
            tokens = json.loads(m.get("clobTokenIds") or "[]")
            if outcomes[:1] != ["Yes"] or not tokens:
                continue
            rows[m["conditionId"]] = {
                "event": event.get("title"), "question": question, "market_id": m.get("id"),
                "condition_id": m["conditionId"], "yes_token": tokens[0], "start": start,
                "end": m.get("endDate"), "closed": m.get("closed"), "outcome_prices": m.get("outcomePrices"),
                "volume": m.get("volume"),
            }
    return sorted(rows.values(), key=lambda r: (r["start"], r["question"]))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    if os.path.exists(args.out):
        raise SystemExit(f"Refusing to overwrite existing file: {args.out}")
    events = [e for q in QUERIES for e in search(q)]
    rows = to_rows(events, args.season)
    with open(args.out, "x", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} markets to {args.out}")


if __name__ == "__main__":
    main()
