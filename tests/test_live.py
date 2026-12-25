"""Live collection: market rules, parsing, keep-first merges, safe uploads, coverage and freshness limits.

No network: Polymarket and Open-Meteo responses are recorded or made up, and releases are a local folder.
"""
import json
from pathlib import Path

import pandas as pd
import pytest
import yaml

import live_collect as lc
import live_freshness as lf
import live_store as ls
from live_rules import is_tracked

FIXTURES = Path(__file__).parent / "fixtures"
REPO = Path(__file__).resolve().parent.parent
NOW = pd.Timestamp("2026-12-25 04:12:00", tz="UTC")


# ----------------------------------------------------------------------------- which markets

@pytest.mark.parametrize("question", [
    "Will any Category 4 hurricane make landfall in the US in before 2027?",
    "Will any Category 5 hurricane make landfall in the US before 2028?",
    "Will 2 or more hurricanes make landfall in the US in 2026?",
    "Will there be 7+ hurricanes during the Atlantic Hurricane Season in 2027?",
    "Will Tropical Storm Andrea strengthen to a hurricane?",
])
def test_atlantic_storm_markets_are_tracked(question):
    assert is_tracked(question)


@pytest.mark.parametrize("question", [   # all seen in the Dec 25, 2026 search results
    "Will a hurricane make landfall in Hawaii before 2027?",
    "Will Miami Hurricanes win the 2027 CFP National Championship?",
    "Will the Carolina Hurricanes make the 2026-27 NHL Playoffs?",
    "Will Tyra Hurricane Black reach the Final of the 2027 PPA Tour Finals?",
    "Will exactly 7 tropical cyclones make landfall in China during 2026?",
    'Will "Flower In A Hurricane - Justice" be the #1 song this week?',
])
def test_other_markets_are_not(question):
    assert not is_tracked(question)


# ----------------------------------------------------------------------------- parsing

def test_book_levels_best_first_and_quote():
    book = json.loads((FIXTURES / "polymarket_book.json").read_text())
    levels, quote = lc.parse_book(book, "0xabc", lc.floor_slot(NOW), NOW)
    bids = [r["price"] for r in levels if r["side"] == "bid"]
    asks = [r["price"] for r in levels if r["side"] == "ask"]
    assert bids == [0.30, 0.28, 0.10] and asks == [0.34, 0.36, 0.90]
    assert quote["best_bid"] == 0.30 and quote["best_ask"] == 0.34 and quote["mid"] == pytest.approx(0.32)
    assert quote["spread"] == pytest.approx(0.04)
    assert quote["bid_depth_5c"] == 25 and quote["ask_depth_5c"] == 14   # within 5 cents of the mid
    assert quote["slot_utc"] == pd.Timestamp("2026-12-25 04:00", tz="UTC")
    assert quote["book_ts_utc"] == pd.Timestamp(1798165533804, unit="ms", tz="UTC")


def test_trade_windows_are_closed_and_fill_gaps_up_to_24_hours():
    assert lc.closed_windows(NOW) == [(pd.Timestamp("2026-12-25 03:30", tz="UTC"),
                                       pd.Timestamp("2026-12-25 04:00", tz="UTC"))]
    early = pd.Timestamp("2026-12-25 04:05", tz="UTC")       # the 03:30-04:00 window closed under 10 minutes ago
    assert lc.closed_windows(early)[-1][1] == pd.Timestamp("2026-12-25 03:30", tz="UTC")
    gap = lc.closed_windows(NOW, last_end=pd.Timestamp("2026-12-25 02:00", tz="UTC"))
    assert [w[0].strftime("%H:%M") for w in gap] == ["02:00", "02:30", "03:00", "03:30"]
    assert len(lc.closed_windows(NOW, last_end=NOW - pd.Timedelta(days=3))) == 48
    assert lc.closed_windows(NOW, last_end=pd.Timestamp("2026-12-25 04:00", tz="UTC")) == []


def test_trade_counts_keep_no_individual_trades():
    pages = [{"data": [{"timestamp": int(pd.Timestamp("2026-12-25 03:40", tz="UTC").timestamp()), "size": "5",
                        "proxy_wallet": "0x00000000000000000000000000000000000000aa", "price": "0.3"},
                       {"timestamp": int(pd.Timestamp("2026-12-25 03:00", tz="UTC").timestamp()), "size": "2"}],
              "pagination": {"has_more": True, "next_cursor": "c"}}]
    windows = lc.closed_windows(NOW)
    trades = lc.fetch_trade_times("0xabc", windows[0][0], fetch=lambda params: pages[0])
    assert trades == [(int(pd.Timestamp("2026-12-25 03:40", tz="UTC").timestamp()), 5.0)]
    rows = lc.count_trades("0xabc", trades, windows, NOW)
    assert rows == [{"condition_id": "0xabc", "window_start_utc": windows[0][0], "window_end_utc": windows[0][1],
                     "n_trades": 1, "volume": 5.0, "ingested_utc": NOW}]


def test_weather_drops_hours_open_meteo_has_not_filled():
    payload = json.loads((FIXTURES / "open_meteo_archive.json").read_text())
    for var in payload["hourly"]:
        if var != "time":
            payload["hourly"][var][-1] = None
    df = lc.weather_frame(NOW.date(), NOW, fetch=lambda *a: payload)
    assert len(df) == 3 * (len(payload["hourly"]["time"]) - 1)
    assert "ingested_utc" in df.columns and "fetched_at" not in df.columns


# ----------------------------------------------------------------------------- storage

def quotes(slot, price, token="t1"):
    return pd.DataFrame([{"slot_utc": pd.Timestamp(slot, tz="UTC"), "token_id": token, "mid": price,
                          "ingested_utc": NOW}])


def test_merge_keeps_the_first_row_and_is_idempotent():
    a = quotes("2026-12-25 04:00", 0.1)
    b = pd.concat([quotes("2026-12-25 04:00", 0.9), quotes("2026-12-25 04:30", 0.2)])
    once = ls.merge_keep_first(a, b, ["token_id", "slot_utc"])
    assert once.mid.tolist() == [0.1, 0.2]
    assert ls.merge_keep_first(once, b, ["token_id", "slot_utc"]).equals(once)


def test_checks_refuse_duplicates_shrinking_and_new_columns():
    a = quotes("2026-12-25 04:00", 0.1)
    with pytest.raises(ls.IntegrityError):
        ls.check(None, pd.concat([a, a]), ["token_id", "slot_utc"], "quotes")
    with pytest.raises(ls.IntegrityError):
        ls.check(pd.concat([a, quotes("2026-12-25 04:30", 0.2)]), a, ["token_id", "slot_utc"], "quotes")
    with pytest.raises(ls.IntegrityError):
        ls.check(a, a.assign(extra=1), ["token_id", "slot_utc"], "quotes")


def test_publish_twice_adds_nothing_and_leaves_one_asset_per_month(tmp_path):
    store = ls.LocalStore(tmp_path)
    frame = pd.concat([quotes("2026-12-31 23:30", 0.1), quotes("2027-01-01 00:00", 0.2)])
    first = ls.publish(store, "quotes", frame, run_id=1)
    again = ls.publish(store, "quotes", frame, run_id=2)
    assert first == {"2026-12": (0, 1, True), "2027-01": (0, 1, True)}
    assert again == {"2026-12": (1, 1, False), "2027-01": (1, 1, False)}
    assert store.list_assets("live-2026-12") == ["quotes-2026-12-r1.1.parquet"]
    ls.publish(store, "quotes", quotes("2026-12-31 23:00", 0.3), run_id=3)
    assert store.list_assets("live-2026-12") == ["quotes-2026-12-r3.1.parquet"]      # old one deleted after
    assert len(ls.read_latest(store, "quotes", "2026-12", tmp_path)[0]) == 2


def test_failed_upload_keeps_the_previous_asset(tmp_path):
    store = ls.LocalStore(tmp_path / "s")
    ls.publish(store, "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)

    def broken(tag, path):
        raise RuntimeError("upload failed")

    store.upload = broken
    with pytest.raises(RuntimeError):
        ls.publish(store, "quotes", quotes("2026-12-25 04:30", 0.2), run_id=2)
    assert store.list_assets("live-2026-12") == ["quotes-2026-12-r1.1.parquet"]


def test_latest_asset_is_the_highest_run_and_attempt():
    names = ["books-2026-12-r9.1.parquet", "books-2026-12-r10.1.parquet", "books-2026-12-r10.2.parquet",
             "quotes-2026-12-r3.1.parquet", "notes.txt"]
    assert ls.latest_assets(names) == {("books", "2026-12"): "books-2026-12-r10.2.parquet",
                                       ("quotes", "2026-12"): "quotes-2026-12-r3.1.parquet"}


def test_markets_keep_first_seen_and_update_last_seen():
    old = lc.markets_frame([{"condition_id": "c", "question": "q", "yes_token": "1", "start_utc": None,
                             "end_utc": None}], NOW)
    new = lc.markets_frame([{"condition_id": "c", "question": "q2", "yes_token": "1", "start_utc": None,
                             "end_utc": None}], NOW + pd.Timedelta(hours=1))
    merged = ls.merge_markets(old, new)
    assert len(merged) == 1 and merged.first_seen_utc[0] == NOW and merged.question[0] == "q2"


@pytest.mark.parametrize("path", ["data/reference", "data/reference/live", "analysis/results", "data/raw"])
def test_live_data_is_never_written_into_frozen_folders(path):
    with pytest.raises(ls.IntegrityError):
        ls.check_out_dir(REPO / path)


def test_run_markets_end_to_end_with_recorded_responses(tmp_path):
    search = {"events": [{"markets": [
        {"conditionId": "0xabc", "question": "Will any Category 5 hurricane make landfall in the US before 2028?",
         "outcomes": '["Yes", "No"]', "clobTokenIds": '["111", "222"]', "closed": False},
        {"conditionId": "0xdef", "question": "Will the Carolina Hurricanes make the 2026-27 NHL Playoffs?",
         "outcomes": '["Yes", "No"]', "clobTokenIds": '["333", "444"]', "closed": False}]}]}
    book = json.loads((FIXTURES / "polymarket_book.json").read_text())
    store = ls.LocalStore(tmp_path)
    kwargs = dict(fetch_book=lambda token: book, search=lambda q: search,
                  fetch_trades=lambda p: {"data": [], "pagination": {"has_more": False}})
    frames, errors = lc.run_markets(store, 1, 1, NOW, **kwargs)
    assert errors == [] and frames["runs"].n_markets[0] == 1 and len(frames["quotes"]) == 1
    assert set(frames["trade_counts"].columns) == {"condition_id", "window_start_utc", "window_end_utc", "n_trades",
                                                   "volume", "ingested_utc"}


# ----------------------------------------------------------------------------- coverage and freshness

def test_coverage_counts_expected_and_captured_slots():
    slots = pd.date_range("2026-12-24 00:00", "2026-12-25 03:30", freq="30min", tz="UTC")
    runs = pd.DataFrame({"slot_utc": slots.delete([10, 11, 40]), "n_books": 5})
    cov, missing = lf.coverage(runs, NOW)       # at 04:12 the 03:30 slot has fully passed, 04:00 has not
    since = cov.set_index("window").loc["since collection began"]
    assert (since.expected, since.captured) == (len(slots), len(slots) - 3)
    assert missing == [slots[10], slots[11], slots[40]]
    day = cov.set_index("window").loc["last 24 hours"]
    assert day.expected == 48 and day.captured == 45          # all three missing slots are in the last day


def test_summary_states_that_cron_can_be_late_or_skipped():
    runs = pd.DataFrame({"slot_utc": [pd.Timestamp("2026-12-25 03:00", tz="UTC")], "n_markets": [5], "n_books": [5],
                         "n_errors": [0], "ingested_utc": [NOW]})
    text, ages = lf.summary_markdown({"runs": runs}, NOW)
    assert "best effort" in text and "coverage" in text
    assert ages.set_index("dataset").loc["runs", "status"] == "ok"
    assert ages.set_index("dataset").loc["quotes", "status"] == "missing"


def test_freshness_limits_match_the_dbt_sources():
    spec = yaml.safe_load((REPO / "weather_markets/models/live/sources.yml").read_text())
    unit = {"hour": "hours", "day": "days"}
    for table in spec["sources"][0]["tables"]:
        f = table["config"]["freshness"]
        warn = pd.Timedelta(**{unit[f["warn_after"]["period"]]: f["warn_after"]["count"]})
        error = pd.Timedelta(**{unit[f["error_after"]["period"]]: f["error_after"]["count"]})
        assert lf.LIMITS[table["name"]] == (warn, error), table["name"]
    assert set(lf.LIMITS) == {t["name"] for t in spec["sources"][0]["tables"]}


# ----------------------------------------------------------------------------- review fixes

def gh_result(returncode, stdout="", stderr=""):
    import subprocess
    return subprocess.CompletedProcess(args=["gh"], returncode=returncode, stdout=stdout, stderr=stderr)


def test_github_list_assets_is_empty_only_when_the_release_does_not_exist(monkeypatch):
    store = ls.GitHubStore(repo="o/r")
    monkeypatch.setattr(ls.subprocess, "run", lambda *a, **k: gh_result(1, stderr="release not found"))
    assert store.list_assets("live-2026-12") == []
    monkeypatch.setattr(ls.subprocess, "run", lambda *a, **k: gh_result(1, stderr="HTTP 502: Bad Gateway"))
    with pytest.raises(ls.StoreError):
        store.list_assets("live-2026-12")


def test_github_ensure_release_does_not_create_on_other_errors(monkeypatch):
    calls = []

    def fake(cmd, **k):
        calls.append(cmd)
        return gh_result(1, stderr="HTTP 401: Bad credentials")

    monkeypatch.setattr(ls.subprocess, "run", fake)
    with pytest.raises(ls.StoreError):
        ls.GitHubStore(repo="o/r").ensure_release("live-2026-12")
    assert not any("create" in c for c in calls)


class Hooked(ls.LocalStore):
    """LocalStore with hooks to simulate failures and races."""
    def __init__(self, root, after_upload=None, corrupt_download=None, fail_list=False):
        super().__init__(root)
        self.after_upload, self.corrupt_download, self.fail_list = after_upload, corrupt_download, fail_list

    def list_assets(self, tag):
        if self.fail_list:
            raise ls.StoreError("gh failed")
        return super().list_assets(tag)

    def upload(self, tag, path):
        super().upload(tag, path)
        if self.after_upload:
            self.after_upload(self, tag, path)

    def download(self, tag, name, dest_dir):
        dest = super().download(tag, name, dest_dir)
        if self.corrupt_download and self.corrupt_download(name):
            Path(dest).write_bytes(b"not parquet")
        return dest


def test_publish_fails_and_deletes_nothing_when_listing_fails(tmp_path):
    ls.publish(ls.LocalStore(tmp_path), "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)
    with pytest.raises(ls.StoreError):
        ls.publish(Hooked(tmp_path, fail_list=True), "quotes", quotes("2026-12-25 04:30", 0.2), run_id=2)
    assert ls.LocalStore(tmp_path).list_assets("live-2026-12") == ["quotes-2026-12-r1.1.parquet"]


def test_publish_deletes_only_assets_it_read(tmp_path):
    ls.publish(ls.LocalStore(tmp_path), "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)

    def race(store, tag, path):   # another writer's asset appears after we read
        if "r2." in Path(path).name:
            (store.root / tag / "quotes-2026-12-r3.1.parquet").write_bytes(Path(path).read_bytes())

    ls.publish(Hooked(tmp_path, after_upload=race), "quotes", quotes("2026-12-25 04:30", 0.2), run_id=2)
    assert ls.LocalStore(tmp_path).list_assets("live-2026-12") == ["quotes-2026-12-r2.1.parquet",
                                                                  "quotes-2026-12-r3.1.parquet"]


def test_publish_into_an_empty_month_deletes_nothing(tmp_path):
    def race(store, tag, path):
        (store.root / tag / "quotes-2026-12-r0.1.parquet").write_bytes(Path(path).read_bytes())

    ls.publish(Hooked(tmp_path, after_upload=race), "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)
    assert "quotes-2026-12-r0.1.parquet" in ls.LocalStore(tmp_path).list_assets("live-2026-12")


def test_publish_fails_when_assets_exist_but_none_can_be_read(tmp_path):
    ls.publish(ls.LocalStore(tmp_path), "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)
    store = Hooked(tmp_path, corrupt_download=lambda name: "r1." in name)
    with pytest.raises(ls.IntegrityError):
        ls.publish(store, "quotes", quotes("2026-12-25 04:30", 0.2), run_id=2)
    assert ls.LocalStore(tmp_path).list_assets("live-2026-12") == ["quotes-2026-12-r1.1.parquet"]


def test_bad_read_back_deletes_the_new_asset_and_keeps_the_old(tmp_path):
    ls.publish(ls.LocalStore(tmp_path), "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)

    def tamper(store, tag, path):   # same row count, different contents
        if "r2." in Path(path).name:
            quotes("2026-12-25 04:00", 0.1).pipe(
                lambda d: pd.concat([d, quotes("2026-12-25 04:30", 0.999)])).to_parquet(
                store.root / tag / Path(path).name, index=False)

    with pytest.raises(ls.IntegrityError):
        ls.publish(Hooked(tmp_path, after_upload=tamper), "quotes", quotes("2026-12-25 04:30", 0.2), run_id=2)
    assert ls.LocalStore(tmp_path).list_assets("live-2026-12") == ["quotes-2026-12-r1.1.parquet"]


def test_partial_upload_is_deleted(tmp_path):
    ls.publish(ls.LocalStore(tmp_path), "quotes", quotes("2026-12-25 04:00", 0.1), run_id=1)

    def partial(store, tag, path):
        (store.root / tag / Path(path).name).write_bytes(Path(path).read_bytes()[:20])
        raise RuntimeError("connection reset")

    with pytest.raises(RuntimeError):
        ls.publish(Hooked(tmp_path, after_upload=partial), "quotes", quotes("2026-12-25 04:30", 0.2), run_id=2)
    assert ls.LocalStore(tmp_path).list_assets("live-2026-12") == ["quotes-2026-12-r1.1.parquet"]


def test_weather_drops_rows_with_any_missing_value():
    payload = json.loads((FIXTURES / "open_meteo_archive.json").read_text())
    payload["hourly"]["pressure_msl"][0] = None          # one value missing in the first hour
    df = lc.weather_frame(NOW.date(), NOW, fetch=lambda *a: payload)
    first = pd.Timestamp(payload["hourly"]["time"][0], tz="UTC")
    assert first not in set(df.event_time) and df.notna().all().all()
    assert len(df) == 3 * (len(payload["hourly"]["time"]) - 1)


def test_coverage_counts_only_slots_that_stored_books():
    slots = pd.date_range("2026-12-25 01:00", "2026-12-25 03:30", freq="30min", tz="UTC")
    runs = pd.DataFrame({"slot_utc": slots, "n_books": [5, 0, 5, 5, 0, 5]})
    cov, missing = lf.coverage(runs, NOW)
    since = cov.set_index("window").loc["since collection began"]
    assert (since.expected, since.captured) == (6, 4)
    assert missing == [slots[1], slots[4]]
