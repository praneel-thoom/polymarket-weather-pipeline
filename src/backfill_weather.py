import requests
import json
from datetime import datetime, timezone

LOCATIONS = {
    "miami": {"lat": 25.77, "lon": -80.19},
    "new_orleans": {"lat": 29.95, "lon": -90.07},
    "houston": {"lat": 29.76, "lon": -95.37}
}

START_DATE = "2026-05-23"
END_DATE = "2026-06-19"

FIELDS = "wind_speed_10m,wind_gusts_10m,surface_pressure,relative_humidity_2m,precipitation,temperature_2m"

def fetch_hourly(lat, lon, start, end):
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start,
        "end_date": end,
        "hourly": FIELDS,
        "timezone": "UTC"
    }
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()

def main():
    all_records = []

    for location_id, coords in LOCATIONS.items():
        print(f"Fetching {location_id}...")
        data = fetch_hourly(coords["lat"], coords["lon"], START_DATE, END_DATE)
        hourly = data["hourly"]
        times = hourly["time"]

        for i, ts in enumerate(times):
            all_records.append({
                "ts": ts + ":00+00:00",
                "location_id": location_id,
                "forecast_time": ts + ":00Z",
                "windSpeed": hourly["wind_speed_10m"][i],
                "windGust": hourly["wind_gusts_10m"][i],
                "windDirection": None,
                "pressureSeaLevel": hourly["surface_pressure"][i],
                "humidity": hourly["relative_humidity_2m"][i],
                "precipitationProbability": None,
                "temperature": hourly["temperature_2m"][i],
                "weatherCode": None
            })

        print(f"  Got {len(times)} hourly records")

    output_path = "data/backfill_weather.jsonl"
    with open(output_path, "w") as f:
        for record in all_records:
            f.write(json.dumps(record) + "\n")

    print(f"Wrote {len(all_records)} records to {output_path}")

if __name__ == "__main__":
    main()
