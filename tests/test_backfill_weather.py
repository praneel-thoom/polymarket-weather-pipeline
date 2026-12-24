"""Parsing and safety tests for backfill_weather.py, using a recorded-format response (no network)."""
import copy
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

import backfill_weather as bw

PAYLOAD = json.loads((Path(__file__).parent / "fixtures" / "open_meteo_archive.json").read_text())
FETCHED = datetime(2026, 12, 24, tzinfo=timezone.utc)


def test_to_frame_parses_the_response():
    frame = bw.to_frame(PAYLOAD, "miami", FETCHED)
    assert list(frame.columns) == bw.COLUMNS
    assert len(frame) == 4
    assert frame["event_time"].iloc[0] == pd.Timestamp("2026-07-15T00:00:00Z")
    assert str(frame["event_time"].dt.tz) == "UTC"
    assert frame["wind_speed_ms"].tolist() == [2.9, 2.6, 2.4, 2.2]
    assert frame["pressure_msl_hpa"].iloc[-1] == 1017.4
    assert set(frame["source"]) == {"open-meteo-archive"}


def test_wrong_units_are_a_hard_failure():
    kmh = copy.deepcopy(PAYLOAD)
    kmh["hourly_units"]["wind_speed_10m"] = "km/h"
    with pytest.raises(ValueError, match="wind_speed_10m"):
        bw.to_frame(kmh, "miami", FETCHED)


def test_write_refuses_an_existing_file(tmp_path):
    out = tmp_path / "weather.parquet"
    out.write_bytes(b"keep me")
    with pytest.raises(FileExistsError):
        bw.write(bw.to_frame(PAYLOAD, "miami", FETCHED), str(out))
    assert out.read_bytes() == b"keep me"


def test_main_refuses_before_fetching(tmp_path, monkeypatch):
    out = tmp_path / "weather.parquet"
    out.write_bytes(b"keep me")
    monkeypatch.setattr(bw, "fetch_hourly", lambda *a: pytest.fail("fetched despite existing output"))
    with pytest.raises(SystemExit, match="Refusing to overwrite"):
        bw.main(["--start", "2026-07-15", "--end", "2026-07-15", "--out", str(out)])


def test_suspect_wind_warns_but_still_writes(tmp_path, monkeypatch, capsys):
    windy = copy.deepcopy(PAYLOAD)
    windy["hourly"]["wind_speed_10m"] = [10.6, 9.4, 8.6, 7.9]  # km/h-sized values, reported as m/s
    monkeypatch.setattr(bw, "fetch_hourly", lambda *a: windy)
    out = tmp_path / "weather.parquet"
    bw.main(["--start", "2026-07-15", "--end", "2026-07-15", "--out", str(out)])

    assert out.exists() and len(pd.read_parquet(out)) == 12
    assert capsys.readouterr().out.count("WARNING") == 3


def test_normal_wind_does_not_warn():
    assert bw.warn_if_wind_suspect(bw.to_frame(PAYLOAD, "miami", FETCHED)) == []
