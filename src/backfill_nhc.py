"""Fetch NHC outlooks and Atlantic public advisories from the Iowa State AFOS archive.

The archive times out on long ranges, so requests are split into short chunks and retried.
Each product is stored with the time NHC issued it (from its WMO header) and the time it was
fetched, so the analysis can show it never used information from the future. Never overwrites.
Chunks are kept in <out>.parts/ until the run finishes, so rerunning after a failure resumes.

Example:
    python src/backfill_nhc.py --start 2025-05-15 --end 2025-12-15 --out data/reference/nhc_raw_2025.json
"""
import argparse
import glob
import json
import os
import shutil
import time
from datetime import date, datetime, timedelta, timezone

import requests

from nhc_text import issued_utc, split_products

ARCHIVE_URL = "https://mesonet.agron.iastate.edu/cgi-bin/afos/retrieve.py"
PRODUCTS = ["TWOAT", "TCPAT1", "TCPAT2", "TCPAT3", "TCPAT4", "TCPAT5"]
HEADERS = {"User-Agent": "weather-markets-research"}


def chunks(start, end, days):
    """Split the inclusive day range [start, end] into windows of at most `days` days."""
    cursor = start
    while cursor <= end:
        stop = min(cursor + timedelta(days=days - 1), end)
        yield cursor, stop
        cursor = stop + timedelta(days=1)


def fetch_chunk(pil, start, end, retries=8, timeout=(10, 90), pause=5):
    params = {"pil": pil, "sdate": start.isoformat(), "edate": (end + timedelta(days=1)).isoformat(),
              "limit": 9999, "fmt": "text"}
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(ARCHIVE_URL, params=params, headers=HEADERS, timeout=timeout)
            response.raise_for_status()
            return response.text
        except requests.RequestException as error:
            if attempt == retries:
                raise RuntimeError(f"{pil} {start}..{end} failed after {retries} tries: {error}") from error
            time.sleep(pause * attempt)


def cached_chunk(pil, start, end, cache_dir):
    """Fetch one chunk, or reuse it from cache_dir, so a failed run resumes where it stopped."""
    path = os.path.join(cache_dir, f"{pil}_{start}_{end}.txt")
    if os.path.exists(path):
        with open(path) as handle:
            return handle.read()
    text = fetch_chunk(pil, start, end)
    with open(path + ".tmp", "w") as handle:
        handle.write(text)
    os.replace(path + ".tmp", path)
    return text


def to_records(raw, start, end):
    """Products issued between start and end (inclusive days, UTC), sorted, without repeats."""
    by_key = {}
    for product in split_products(raw):
        ts = issued_utc(product)
        if start <= ts.date() <= end:
            by_key[(ts, product.strip())] = {"issued_utc": ts.isoformat(), "text": product.strip()}
    return [by_key[k] for k in sorted(by_key)]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD (UTC)")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="last day, inclusive (UTC)")
    parser.add_argument("--out", required=True, help="output .json; must not exist")
    parser.add_argument("--products", nargs="+", default=PRODUCTS)
    parser.add_argument("--chunk-days", type=int, default=7)
    parser.add_argument("--raw-dir", help="build from archive responses saved earlier instead of fetching: "
                                          "every <PRODUCT>*.txt file in this folder (for when the archive is down)")
    args = parser.parse_args(argv)
    if args.end < args.start:
        parser.error("--end is before --start")
    return args


def main(argv=None):
    args = parse_args(argv)
    if os.path.exists(args.out):
        raise SystemExit(f"Refusing to overwrite existing file: {args.out}")
    cache_dir = args.out + ".parts"
    out = {"source": ARCHIVE_URL, "fetched_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "start": args.start.isoformat(), "end": args.end.isoformat(), "products": {}}
    if args.raw_dir:
        saved = sorted(glob.glob(os.path.join(args.raw_dir, "*.txt")))
        mtimes = [datetime.fromtimestamp(os.path.getmtime(f), timezone.utc) for f in saved]
        out["fetched_utc"] = max(mtimes).isoformat(timespec="seconds")
        out["fetched_note"] = "built with --raw-dir from archive responses saved earlier; time is the newest file"
    else:
        os.makedirs(cache_dir, exist_ok=True)
    for pil in args.products:
        if args.raw_dir:
            files = sorted(glob.glob(os.path.join(args.raw_dir, f"{pil}*.txt")))
            if not files:
                raise SystemExit(f"No saved responses for {pil} in {args.raw_dir}")
            raw = "\x01".join(open(f, encoding="latin-1").read() for f in files)
        else:
            raw = "".join(cached_chunk(pil, lo, hi, cache_dir)
                          for lo, hi in chunks(args.start, args.end, args.chunk_days))
        out["products"][pil] = to_records(raw, args.start, args.end)
        print(f"{pil}: {len(out['products'][pil])} products")
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "x") as handle:
        json.dump(out, handle, indent=1)
    if os.path.isdir(cache_dir):
        shutil.rmtree(cache_dir)
    print(f"Wrote {args.out}")


if __name__ == "__main__":
    main()
