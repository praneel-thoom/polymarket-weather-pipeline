"""Tests against tests/fixtures/weather_bad_rows.csv, a made-up fixture that reproduces two real defects
found in the Delta backup: backfill wind stored in km/h, and duplicated weather rows."""
from pathlib import Path

import pandas as pd
import pytest

from quality_checks import duplicate_keys, wind_unit_suspect

FIXTURE = Path(__file__).parent / "fixtures" / "weather_bad_rows.csv"
KEY = ["event_time", "location_id"]


@pytest.fixture
def rows():
    return pd.read_csv(FIXTURE, parse_dates=["event_time"])


def test_kmh_batch_is_flagged_by_median(rows):
    flags = wind_unit_suspect(rows, "wind_speed", "batch").set_index("batch")
    assert bool(flags.loc["backfill_kmh", "suspect"])


def test_single_hurricane_reading_does_not_flag_an_ms_batch(rows):
    flags = wind_unit_suspect(rows, "wind_speed", "batch").set_index("batch")
    assert rows["wind_speed"].max() == 35.0
    assert not bool(flags.loc["live_ms", "suspect"])


def test_converted_batch_passes(rows):
    converted = rows.assign(wind_speed=rows["wind_speed"].where(rows["batch"] != "backfill_kmh",
                                                                rows["wind_speed"] / 3.6))
    assert not wind_unit_suspect(converted, "wind_speed", "batch")["suspect"].any()


def test_exact_duplicate_is_found_and_not_conflicting(rows):
    dups = duplicate_keys(rows, KEY).set_index(KEY)
    exact = dups.loc[(pd.Timestamp("2026-07-14T01:00:00Z"), "houston")]
    assert exact["copies"] == 2 and not exact["conflicting"]


def test_conflicting_duplicate_is_found(rows):
    dups = duplicate_keys(rows, KEY).set_index(KEY)
    conflict = dups.loc[(pd.Timestamp("2026-08-02T00:00:00Z"), "miami")]
    assert conflict["copies"] == 2 and conflict["conflicting"]


def test_only_the_two_planted_keys_are_duplicated(rows):
    assert len(duplicate_keys(rows, KEY)) == 2


def test_distinct_removes_exact_copies_but_not_conflicts(rows):
    remaining = duplicate_keys(rows.drop_duplicates(), KEY)
    assert len(remaining) == 1 and remaining["conflicting"].all()
