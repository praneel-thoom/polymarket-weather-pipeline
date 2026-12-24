"""Fetch hourly modelled historical weather from the Open-Meteo archive API.

Weather data by Open-Meteo.com (https://open-meteo.com/), licensed under
CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/).

Example:
    python src/backfill_weather.py --start 2026-05-23 --end 2026-08-17 \
        --out data/raw/weather_open_meteo.parquet
"""
import argparse
import os
from datetime import date, datetime, timezone

import pandas as pd
import requests

from quality_checks import wind_unit_suspect

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

LOCATIONS = {
    "miami": {"lat": 25.77, "lon": -80.19},
    "new_orleans": {"lat": 29.95, "lon": -90.07},
    "houston": {"lat": 29.76, "lon": -95.37},
}

# Open-Meteo variable -> (output column, unit Open-Meteo must report)
VARIABLES = {
    "wind_speed_10m": ("wind_speed_ms", "m/s"),
    "wind_gusts_10m": ("wind_gust_ms", "m/s"),
    "pressure_msl": ("pressure_msl_hpa", "hPa"),
    "relative_humidity_2m": ("relative_humidity_pct", "%"),
    "temperature_2m": ("temperature_c", "°C"),
}

COLUMNS = ["event_time", "location_id", "latitude", "longitude",
           *[col for col, _ in VARIABLES.values()], "source", "fetched_at"]


def fetch_hourly(lat, lon, start, end):
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start,
        "end_date": end,
        "hourly": ",".join(VARIABLES),
        "wind_speed_unit": "ms",
        "temperature_unit": "celsius",
        "timezone": "UTC",
    }
    response = requests.get(ARCHIVE_URL, params=params, timeout=60)
    response.raise_for_status()
    return response.json()


def check_units(payload):
    """Fail loudly unless Open-Meteo reports exactly the units we expect."""
    reported = payload.get("hourly_units", {})
    wrong = {var: reported.get(var) for var, (_, unit) in VARIABLES.items()
             if reported.get(var) != unit}
    if wrong:
        raise ValueError(f"Unexpected units from Open-Meteo: {wrong}")


def to_frame(payload, location_id, fetched_at):
    check_units(payload)
    hourly = payload["hourly"]
    frame = pd.DataFrame({
        "event_time": pd.to_datetime(hourly["time"], utc=True),
        "location_id": location_id,
        "latitude": payload["latitude"],
        "longitude": payload["longitude"],
        **{col: hourly[var] for var, (col, _) in VARIABLES.items()},
        "source": "open-meteo-archive",
        "fetched_at": fetched_at,
    })
    return frame[COLUMNS]


def warn_if_wind_suspect(frame):
    """Warn, without stopping, when a city's median wind looks too high for m/s.

    The hard protection is check_units: Open-Meteo must report m/s. This is a second look at the values,
    and a warning only, because a hurricane can make a real m/s median high.
    """
    flags = wind_unit_suspect(frame, "wind_speed_ms", "location_id")
    suspect = flags[flags["suspect"]]
    for row in suspect.itertuples():
        print(f"WARNING: {row.location_id} median wind {row.median:.1f} m/s over {row.rows} rows is unusually high; "
              "check the units before using this file")
    return suspect["location_id"].tolist()


def write(frame, out):
    """Write parquet or jsonl, refusing to replace an existing file."""
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    if out.endswith(".parquet"):
        with open(out, "xb") as handle:
            frame.to_parquet(handle, index=False)
    elif out.endswith(".jsonl"):
        with open(out, "x") as handle:
            frame.to_json(handle, orient="records", lines=True, date_format="iso")
    else:
        raise ValueError("--out must end in .parquet or .jsonl")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD (UTC)")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive, YYYY-MM-DD (UTC)")
    parser.add_argument("--out", help="output .parquet or .jsonl; must not exist")
    args = parser.parse_args(argv)
    if args.end < args.start:
        parser.error("--end is before --start")
    args.out = args.out or f"data/raw/weather_open_meteo_{args.start}_{args.end}.parquet"
    return args


def main(argv=None):
    args = parse_args(argv)
    if os.path.exists(args.out):
        raise SystemExit(f"Refusing to overwrite existing file: {args.out}")
    fetched_at = datetime.now(timezone.utc)
    frames = []
    for location_id, coords in LOCATIONS.items():
        payload = fetch_hourly(coords["lat"], coords["lon"], args.start.isoformat(), args.end.isoformat())
        frame = to_frame(payload, location_id, fetched_at)
        print(f"{location_id}: {len(frame)} hourly rows")
        frames.append(frame)
    result = pd.concat(frames, ignore_index=True).sort_values(["event_time", "location_id"])
    warn_if_wind_suspect(result)
    write(result, args.out)
    print(f"Wrote {len(result)} rows to {args.out}")


if __name__ == "__main__":
    main()
