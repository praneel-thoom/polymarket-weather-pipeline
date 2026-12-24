import requests
import json
from datetime import datetime, timezone

TOKEN_ID = "42720822307141028194547821734867004050436183856119350616784794533947314314892"
MARKET_ID = "cat5_hurricane_us_2026"

def fetch_history(token_id):
    url = "https://clob.polymarket.com/prices-history"
    params = {
        "market": token_id,
        "interval": "max",
        "fidelity": 60
    }
    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    return response.json()["history"]

def main():
    print("Fetching Polymarket price history...")
    history = fetch_history(TOKEN_ID)

    records = []
    for point in history:
        records.append({
            "ts": datetime.fromtimestamp(point["t"], tz=timezone.utc).isoformat(),
            "market_id": MARKET_ID,
            "token_id": TOKEN_ID,
            "yes_price": point["p"]
        })

    output_path = "data/backfill_polymarket.jsonl"
    with open(output_path, "w") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")

    print(f"Wrote {len(records)} records to {output_path}")
    print(f"Date range: {records[0]['ts']} to {records[-1]['ts']}")

if __name__ == "__main__":
    main()
