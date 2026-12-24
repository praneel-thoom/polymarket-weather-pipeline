"""Parsing and safety tests for backfill_polymarket.py, using a recorded-format response (no network)."""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import backfill_polymarket as bp

PAYLOAD = json.loads((Path(__file__).parent / "fixtures" / "polymarket_prices_history.json").read_text())


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


def test_chunks_are_contiguous_and_at_most_15_days():
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = start + timedelta(days=40)
    parts = list(bp.chunks(start, end))
    assert len(parts) == 3
    assert parts[0][0] == start and parts[-1][1] == end
    assert all(b - a <= timedelta(days=15) for a, b in parts)
    assert all(parts[i][1] == parts[i + 1][0] for i in range(len(parts) - 1))


def test_to_records_sorts_and_drops_repeated_timestamps():
    records = bp.to_records(PAYLOAD["data"], "m", "t")
    assert [r["ts"] for r in records] == sorted({r["ts"] for r in records})
    assert len(records) == 4
    assert records[1] == {"ts": "2026-12-22T00:00:00+00:00", "market_id": "m", "token_id": "t",
                          "yes_price": 0.005, "resolution_seconds": 600}


def test_paginated_response_stops(monkeypatch):
    paged = dict(PAYLOAD, pagination={"has_more": True})
    monkeypatch.setattr(bp.requests, "get", lambda *a, **k: FakeResponse(paged))
    start = datetime(2026, 12, 22, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError, match="paginated"):
        bp.fetch_chunk("t", start, start + timedelta(days=1), 600)


def test_main_keeps_only_the_requested_days_and_never_overwrites(tmp_path, monkeypatch):
    calls = []

    def fake_get(url, params, timeout):
        calls.append(params)
        return FakeResponse(PAYLOAD)

    monkeypatch.setattr(bp.requests, "get", fake_get)
    out = tmp_path / "prices.jsonl"
    bp.main(["--start", "2026-12-22", "--end", "2026-12-22", "--out", str(out)])
    records = [json.loads(line) for line in out.read_text().splitlines()]

    assert [r["ts"][11:16] for r in records] == ["00:00", "00:10", "00:40"]  # 23:50 the day before is dropped
    assert calls[0]["bucket_seconds"] == 600 and calls[0]["end"] - calls[0]["start"] == 86400
    with pytest.raises(SystemExit, match="Refusing to overwrite"):
        bp.main(["--start", "2026-12-22", "--end", "2026-12-22", "--out", str(out)])
