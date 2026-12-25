"""Trades fetch tests with a made-up response (no network). The fixture's wallets and names are invented."""
import json
from pathlib import Path

import pandas as pd
import pytest

import backfill_trades as bt

PAYLOAD = json.loads((Path(__file__).parent / "fixtures" / "polymarket_trades.json").read_text())
IDENTIFYING = {"proxy_wallet", "name", "pseudonym", "bio", "profile_image", "profile_image_optimized",
               "transaction_hash"}


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


def test_fetch_follows_the_cursor_and_keeps_no_identifying_fields(monkeypatch):
    pages = [dict(PAYLOAD, pagination={"has_more": True, "next_cursor": "c1"}), PAYLOAD]
    calls = []

    def fake_get(url, params, headers, timeout):
        calls.append(params)
        return FakeResponse(pages[len(calls) - 1])

    monkeypatch.setattr(bt.requests, "get", fake_get)
    trades = bt.fetch_market("0xabc", pause=0)
    assert len(trades) == 4 and calls[1]["cursor"] == "c1" and "cursor" not in calls[0]
    assert all(set(t) == set(bt.KEEP) for t in trades)
    assert not IDENTIFYING & set(trades[0])


def test_to_frame_converts_no_trades_to_yes_prices():
    df = bt.to_frame([{k: t[k] for k in bt.KEEP} for t in PAYLOAD["data"]], "2026-12-24T00:00:00+00:00")
    assert df["yes_price"].round(6).tolist() == [0.2, 0.3]
    assert df["ts"].iloc[0] == pd.Timestamp("2025-10-09 08:53:20", tz="UTC")
    assert not IDENTIFYING & set(df.columns)


def test_main_never_overwrites(tmp_path, monkeypatch):
    markets = tmp_path / "m.csv"
    markets.write_text("condition_id\n0xabc\n0xabc\n")
    monkeypatch.setattr(bt, "fetch_market", lambda cid: [{k: t[k] for k in bt.KEEP} for t in PAYLOAD["data"]])
    out = tmp_path / "trades.parquet"
    bt.main(["--markets", str(markets), "--out", str(out)])
    assert len(pd.read_parquet(out)) == 2  # the repeated condition id is fetched once
    with pytest.raises(SystemExit, match="Refusing to overwrite"):
        bt.main(["--markets", str(markets), "--out", str(out)])
