"""Storage for live data: monthly GitHub Release assets in this repo, never git commits.

Each dataset has a key. Publishing a batch downloads the month's current asset, appends the new
rows, keeps the first row for each key, checks the result, uploads it under a new name, reads it
back, and only then deletes the older asset. So a rerun adds nothing, a failed upload loses nothing,
and git history does not grow with data.

Asset names: <dataset>-<YYYY-MM>-r<run id>.<attempt>.parquet in the release tagged live-<YYYY-MM>.
"""
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import pandas as pd

# dataset -> (key columns, time column that decides the month)
DATASETS = {
    "runs": (["slot_utc"], "slot_utc"),
    "markets": (["condition_id", "seen_month"], "last_seen_utc"),
    "books": (["token_id", "slot_utc", "side", "level"], "slot_utc"),
    "quotes": (["token_id", "slot_utc"], "slot_utc"),
    "trade_counts": (["condition_id", "window_end_utc"], "window_end_utc"),
    "weather": (["location_id", "event_time"], "event_time"),
}
ASSET = re.compile(r"^(?P<dataset>[a-z_]+)-(?P<month>\d{4}-\d{2})-r(?P<run>\d+)\.(?P<attempt>\d+)\.parquet$")
ATTRIBUTION = ("Live data for polymarket-weather-pipeline. Polymarket order books, quotes and trade counts "
               "(no individual trades). Weather data by Open-Meteo.com (https://open-meteo.com/), CC BY 4.0 "
               "(https://creativecommons.org/licenses/by/4.0/): hourly modelled historical conditions, "
               "selected variables and locations, converted to parquet.")
REPO = Path(__file__).resolve().parent.parent
PROTECTED = ("data/reference", "data/raw", "data/sample", "data/marts", "analysis")


class IntegrityError(RuntimeError):
    pass


def check_out_dir(path, repo=REPO):
    """Refuse to write live data into folders that hold frozen or committed data."""
    resolved = Path(path).resolve()
    for protected in PROTECTED:
        root = (repo / protected).resolve()
        if resolved == root or root in resolved.parents:
            raise IntegrityError(f"live data must not be written under {protected}/")
    return resolved


def month_of(series):
    return pd.to_datetime(series, utc=True).dt.strftime("%Y-%m")


def merge_keep_first(old, new, key):
    """Old rows, then new rows whose key is not already present. Order within each is kept."""
    if old is None or old.empty:
        combined = new
    else:
        combined = pd.concat([old, new], ignore_index=True)
    return combined.drop_duplicates(subset=key, keep="first").reset_index(drop=True)


def merge_markets(old, new):
    """Market registry: one row per market and month, first_seen kept, last_seen and metadata updated."""
    if old is None or old.empty:
        return new.reset_index(drop=True)
    both = pd.concat([old, new], ignore_index=True)
    first = both.groupby(["condition_id", "seen_month"])["first_seen_utc"].min()
    latest = both.sort_values("last_seen_utc").drop_duplicates(["condition_id", "seen_month"], keep="last")
    latest = latest.set_index(["condition_id", "seen_month"])
    latest["first_seen_utc"] = first
    return latest.reset_index()[old.columns].sort_values(["first_seen_utc", "condition_id"]).reset_index(drop=True)


def check(old, merged, key, dataset):
    """Keys unique, same columns as before, never fewer rows than before."""
    if merged[key].duplicated().any():
        raise IntegrityError(f"{dataset}: duplicate keys after merge")
    if old is not None and not old.empty:
        if list(old.columns) != list(merged.columns):
            raise IntegrityError(f"{dataset}: columns changed from {list(old.columns)} to {list(merged.columns)}")
        if len(merged) < len(old):
            raise IntegrityError(f"{dataset}: {len(old)} rows would shrink to {len(merged)}")


def latest_assets(names):
    """{(dataset, month): newest asset name} from a list of asset names."""
    best = {}
    for name in names:
        m = ASSET.match(name)
        if not m:
            continue
        k = (m["dataset"], m["month"])
        rank = (int(m["run"]), int(m["attempt"]))
        if k not in best or rank > best[k][0]:
            best[k] = (rank, name)
    return {k: v[1] for k, v in best.items()}


class GitHubStore:
    """Release assets through the gh CLI (GH_TOKEN or GITHUB_TOKEN must be set in Actions)."""

    def __init__(self, repo=None):
        self.repo = repo or os.environ.get("GITHUB_REPOSITORY")

    def _gh(self, *args, check=True):
        cmd = ["gh", *args] + (["--repo", self.repo] if self.repo else [])
        return subprocess.run(cmd, check=check, capture_output=True, text=True)

    def list_assets(self, tag):
        out = self._gh("release", "view", tag, "--json", "assets", check=False)
        if out.returncode != 0:
            return []
        return [a["name"] for a in json.loads(out.stdout)["assets"]]

    def ensure_release(self, tag):
        if self._gh("release", "view", tag, check=False).returncode != 0:
            self._gh("release", "create", tag, "--title", f"Live data {tag[5:]}", "--notes", ATTRIBUTION,
                     "--latest=false")

    def download(self, tag, name, dest_dir):
        self._gh("release", "download", tag, "--pattern", name, "--dir", str(dest_dir), "--clobber")
        return Path(dest_dir) / name

    def upload(self, tag, path):
        self._gh("release", "upload", tag, str(path))

    def delete(self, tag, name):
        self._gh("release", "delete-asset", tag, name, "--yes")


class LocalStore:
    """The same interface backed by folders, for tests and local runs."""

    def __init__(self, root):
        self.root = Path(root)

    def list_assets(self, tag):
        folder = self.root / tag
        return sorted(p.name for p in folder.iterdir()) if folder.exists() else []

    def ensure_release(self, tag):
        (self.root / tag).mkdir(parents=True, exist_ok=True)

    def download(self, tag, name, dest_dir):
        dest = Path(dest_dir) / name
        shutil.copy(self.root / tag / name, dest)
        return dest

    def upload(self, tag, path):
        shutil.copy(path, self.root / tag / Path(path).name)

    def delete(self, tag, name):
        (self.root / tag / name).unlink()


def read_latest(store, dataset, month, workdir):
    """The current asset of one dataset and month as a DataFrame, or None."""
    tag = f"live-{month}"
    name = latest_assets(store.list_assets(tag)).get((dataset, month))
    if name is None:
        return None, None
    return pd.read_parquet(store.download(tag, name, workdir)), name


def publish(store, dataset, frame, run_id, attempt=1):
    """Merge `frame` into the monthly assets of `dataset`. Returns {month: (old rows, new rows, uploaded)}."""
    key, time_col = DATASETS[dataset]
    report = {}
    if frame is None or frame.empty:
        return report
    with tempfile.TemporaryDirectory() as workdir:
        for month, part in frame.groupby(month_of(frame[time_col])):
            tag = f"live-{month}"
            old, old_name = read_latest(store, dataset, month, workdir)
            part = part.reset_index(drop=True)
            merged = merge_markets(old, part) if dataset == "markets" else merge_keep_first(old, part, key)
            check(old, merged, key, dataset)
            if old is not None and merged.equals(old):
                report[month] = (len(old), len(merged), False)
                continue
            name = f"{dataset}-{month}-r{run_id}.{attempt}.parquet"
            path = Path(workdir) / "out" / name
            path.parent.mkdir(exist_ok=True)
            merged.to_parquet(path, index=False)
            store.ensure_release(tag)
            store.upload(tag, path)
            check_dir = Path(workdir) / "verify"
            check_dir.mkdir(exist_ok=True)
            back = pd.read_parquet(store.download(tag, name, check_dir))
            if len(back) != len(merged):
                raise IntegrityError(f"{dataset} {month}: uploaded asset reads back {len(back)} rows, "
                                     f"expected {len(merged)}")
            for stale in store.list_assets(tag):
                m = ASSET.match(stale)
                if m and m["dataset"] == dataset and m["month"] == month and stale != name:
                    store.delete(tag, stale)
            report[month] = (0 if old is None else len(old), len(merged), True)
    return report
