"""Freshness and coverage of the live data, for the hourly freshness workflow.

1. Downloads the current and previous month's assets into data/live/current/<dataset>.parquet.
2. Writes a summary (to $GITHUB_STEP_SUMMARY when set): latest fetch per dataset and its age,
   and expected against captured 30-minute slots over the last 24 hours, 7 days and since collection began.
3. Exits non-zero if there is no live data or the latest run tracked no market.

The age limits are enforced separately by `dbt source freshness` (weather_markets/models/live/sources.yml),
which fails the workflow visibly. LIMITS below must match that file; a test checks they do.

GitHub cron is best effort: scheduled runs can start late or be skipped when Actions is busy, so missing
slots are expected now and then. The coverage table shows how often it happens.
"""
import argparse
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd

import live_store as ls

LIVE_DIR = Path(__file__).resolve().parent.parent / "data" / "live" / "current"
DATASETS = ["runs", "markets", "books", "quotes", "trade_counts", "weather"]
# dataset -> (warn after, error after), on ingested_utc
LIMITS = {
    "quotes": (pd.Timedelta(hours=2), pd.Timedelta(hours=4)),
    "books": (pd.Timedelta(hours=2), pd.Timedelta(hours=4)),
    "trade_counts": (pd.Timedelta(hours=2), pd.Timedelta(hours=4)),
    "runs": (pd.Timedelta(hours=2), pd.Timedelta(hours=4)),
    "weather": (pd.Timedelta(days=2), pd.Timedelta(days=3)),
}
MAX_MISSING_LISTED = 48


def download(store, now, out_dir=LIVE_DIR):
    out = ls.check_out_dir(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    months = [(now.replace(day=1) - pd.Timedelta(days=1)).strftime("%Y-%m"), now.strftime("%Y-%m")]
    frames = {}
    with tempfile.TemporaryDirectory() as tmp:
        for dataset in DATASETS:
            parts = [ls.read_latest(store, dataset, m, tmp)[0] for m in months]
            parts = [p for p in parts if p is not None and len(p)]
            if parts:
                frames[dataset] = pd.concat(parts, ignore_index=True)
                frames[dataset].to_parquet(out / f"{dataset}.parquet", index=False)
            elif (out / f"{dataset}.parquet").exists():
                (out / f"{dataset}.parquet").unlink()
    return frames


def expected_slots(start, now):
    """Every 30-minute slot from `start` whose half hour has fully passed by `now`."""
    last = (now - pd.Timedelta(minutes=30)).floor("30min")
    return pd.date_range(start.floor("30min"), last, freq="30min") if last >= start else pd.DatetimeIndex([])


def coverage(runs, now):
    """Captured against expected slots for the last 24 hours, the last 7 days and all data, plus missing slots.

    A slot counts as captured only if its run stored at least one order book.
    """
    stored = runs[runs["n_books"] > 0]
    if stored.empty:
        return pd.DataFrame(columns=["window", "expected", "captured", "coverage_pct"]), []
    captured = set(pd.to_datetime(stored["slot_utc"], utc=True))
    start = min(captured)
    rows, missing_7d = [], []
    for label, since in (("last 24 hours", now - pd.Timedelta(hours=24)), ("last 7 days", now - pd.Timedelta(days=7)),
                         ("since collection began", start)):
        expected = expected_slots(max(start, since), now)
        got = [s for s in expected if s in captured]
        rows.append({"window": label, "expected": len(expected), "captured": len(got),
                     "coverage_pct": round(100 * len(got) / len(expected), 1) if len(expected) else float("nan")})
        if label == "last 7 days":
            missing_7d = [s for s in expected if s not in captured]
    return pd.DataFrame(rows), missing_7d


def ages(frames, now):
    rows = []
    for dataset, (warn, error) in LIMITS.items():
        df = frames.get(dataset)
        latest = pd.to_datetime(df["ingested_utc"], utc=True).max() if df is not None and len(df) else pd.NaT
        age = now - latest if latest is not pd.NaT else None
        status = "missing" if age is None else "error" if age > error else "warn" if age > warn else "ok"
        rows.append({"dataset": dataset, "latest_ingested_utc": latest, "age": age, "warn_after": warn,
                     "error_after": error, "status": status})
    return pd.DataFrame(rows)


def summary_markdown(frames, now):
    lines = [f"## Live data freshness at {now:%Y-%m-%d %H:%M} UTC", ""]
    age_tbl = ages(frames, now)
    lines += ["| dataset | latest fetch (UTC) | age | warn after | error after | status |", "|-|-|-|-|-|-|"]
    for r in age_tbl.itertuples():
        lines.append(f"| {r.dataset} | {r.latest_ingested_utc} | {r.age} | {r.warn_after} | {r.error_after} | "
                     f"{r.status} |")
    lines.append("")
    runs = frames.get("runs")
    if runs is not None and len(runs):
        cov, missing = coverage(runs, now)
        latest = runs.sort_values("slot_utc").iloc[-1]
        lines += [f"Latest run: slot {latest.slot_utc}, {latest.n_markets} markets, {latest.n_books} books, "
                  f"{latest.n_errors} errors.", "",
                  "### 30-minute slot coverage", "", "| window | expected | captured | coverage |", "|-|-|-|-|"]
        lines += [f"| {r.window} | {r.expected} | {r.captured} | {r.coverage_pct}% |" for r in cov.itertuples()]
        lines.append("")
        if missing:
            shown = ", ".join(f"{s:%m-%d %H:%M}" for s in missing[-MAX_MISSING_LISTED:])
            lines.append(f"Missing slots in the last 7 days ({len(missing)}; latest {MAX_MISSING_LISTED} shown): "
                         f"{shown}")
        else:
            lines.append("No missing slots in the last 7 days.")
        lines += ["", "GitHub cron is best effort: scheduled runs can start late or be skipped, so some missing "
                      "slots are expected. A late run counts for the slot it starts in."]
    return "\n".join(lines), age_tbl


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--store", default="github", help="github (default) or local:<folder>")
    parser.add_argument("--out-dir", default=str(LIVE_DIR))
    args = parser.parse_args(argv)
    now = pd.Timestamp.now(tz="UTC").floor("s")
    if args.store.startswith("local:"):
        store = ls.LocalStore(args.store[len("local:"):])
    else:
        store = ls.GitHubStore()
    frames = download(store, now, args.out_dir)
    text, _ = summary_markdown(frames, now)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as handle:
            handle.write(text + "\n")
    runs = frames.get("runs")
    if runs is None or runs.empty:
        sys.exit("FAIL: no live runs found")
    if runs.sort_values("slot_utc").iloc[-1]["n_markets"] == 0:
        sys.exit("FAIL: the latest run tracked no market")


if __name__ == "__main__":
    main()
