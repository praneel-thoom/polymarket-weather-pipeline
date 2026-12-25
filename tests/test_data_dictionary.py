"""docs/DATA_DICTIONARY.md matches a fresh run of its script, and its live columns match the collector."""
import importlib.util
import json
from pathlib import Path

import pandas as pd

import live_collect as lc
import live_store as ls

REPO = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).parent / "fixtures"
spec = importlib.util.spec_from_file_location("make_data_dictionary", REPO / "scripts" / "make_data_dictionary.py")
mdd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mdd)
NOW = pd.Timestamp("2026-12-25 04:12:00", tz="UTC")


def test_dictionary_is_up_to_date():
    assert (REPO / "docs" / "DATA_DICTIONARY.md").read_text() == mdd.build(), \
        "run: .venv/bin/python scripts/make_data_dictionary.py"


def test_every_committed_data_file_is_described():
    import subprocess
    tracked = subprocess.run(["git", "ls-files", "data", "analysis"], cwd=REPO, capture_output=True, text=True,
                             check=True).stdout.split()
    data = {p for p in tracked if p.endswith((".parquet", ".csv", ".json"))}
    described = {f[0] for f in mdd.FILES} | {p for p, _ in mdd.NHC} | {"data/sample/manifest.json"}
    assert data <= described, data - described


def test_live_columns_match_what_the_collector_writes(tmp_path):
    search = {"events": [{"markets": [
        {"conditionId": "0xabc", "question": "Will any Category 5 hurricane make landfall in the US before 2028?",
         "outcomes": '["Yes", "No"]', "clobTokenIds": '["111", "222"]', "closed": False}]}]}
    book = json.loads((FIXTURES / "polymarket_book.json").read_text())
    frames, _ = lc.run_markets(ls.LocalStore(tmp_path), 1, 1, NOW, fetch_book=lambda t: book,
                               search=lambda q: search,
                               fetch_trades=lambda p: {"data": [], "pagination": {"has_more": False}})
    payload = json.loads((FIXTURES / "open_meteo_archive.json").read_text())
    frames["weather"] = lc.weather_frame(NOW.date(), NOW, fetch=lambda *a: payload)
    for name, cols in mdd.LIVE.items():
        assert list(frames[name].columns) == cols, name
