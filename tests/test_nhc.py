"""NHC parsing and fetch tests, using recorded Iowa State archive text (no network)."""
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

import backfill_nhc as bn
import nhc_text as nt

FIXTURES = Path(__file__).parent / "fixtures"
DUMP = (FIXTURES / "nhc_iowa_dump.txt").read_text()
REPO_2026 = Path(__file__).resolve().parent.parent / "data" / "reference" / "nhc_raw_2026.json"


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


def test_split_products_finds_every_product():
    assert len(nt.split_products(DUMP)) == 4  # one outlook appears twice on purpose


def test_outlook_time_comes_from_the_wmo_header_not_the_synoptic_hour():
    outlook = nt.parse_outlook(nt.split_products(DUMP)[0])
    assert outlook["issued_utc"] == utc(2025, 10, 18, 23, 41)  # labelled 00 UTC in a synoptic table
    assert outlook["chances_7day"] == [40, 0]  # "medium...40 percent" and "low...near 0 percent"


def test_outlook_with_no_systems_has_no_chances():
    assert nt.parse_outlook(nt.split_products(DUMP)[1])["chances_7day"] == []


def test_advisory_issued_late_evening_local_is_the_next_utc_day():
    adv = nt.parse_advisory(nt.split_products(DUMP)[2])
    assert adv == {"storm_id": "AL052025", "issued_utc": utc(2025, 8, 22, 2, 32), "headline": "Hurricane Erin",
                   "advisory": 43, "intermediate": False, "wind_mph": 100}


def test_outlook_is_not_an_advisory():
    assert nt.parse_advisory(nt.split_products(DUMP)[0]) is None


@pytest.mark.parametrize("header,local,expected", [
    ("ABNT20 KNHC 010330", "1130 PM EDT Tue Sep 30 2025", utc(2025, 10, 1, 3, 30)),  # month rollover
    ("ABNT20 KNHC 311800", "200 PM EDT Fri Oct 31 2025", utc(2025, 10, 31, 18, 0)),
    ("ABNT20 KNHC 010000", "800 PM EST SUN NOV 30 2025", utc(2025, 12, 1, 0, 0)),  # upper case
    ("WTNT32 KNHC 252343", "1200 AM GMT Fri Sep 26 2025", utc(2025, 9, 25, 23, 43)),  # sent before nominal time
])
def test_issued_utc_handles_rollover_and_case(header, local, expected):
    assert nt.issued_utc(f"{header}\nTWOAT\n\n{local}\n") == expected


def test_issued_utc_rejects_a_header_that_does_not_match_the_date():
    with pytest.raises(ValueError):
        nt.issued_utc("ABNT20 KNHC 150000\nTWOAT\n\n800 PM EDT Sat Oct 18 2025\n")


@pytest.mark.parametrize("mph,cat", [(73, 0), (74, 1), (95, 1), (96, 2), (111, 3), (130, 4), (156, 4), (157, 5)])
def test_category_thresholds(mph, cat):
    assert nt.category(mph) == cat


def test_isaias_first_advisory_in_the_2026_reference_file():
    raw = json.loads(REPO_2026.read_text())
    advisories = [a for k in range(1, 6) for a in map(nt.parse_advisory, nt.split_products(raw[f"TCPAT{k}"])) if a]
    isaias = min((a for a in advisories if a["storm_id"] == "AL092026"), key=lambda a: a["issued_utc"])
    assert (isaias["issued_utc"], isaias["advisory"]) == (utc(2026, 10, 6, 20, 38), 1)


def test_chunks_cover_the_range_without_gaps():
    parts = list(bn.chunks(date(2025, 8, 1), date(2025, 8, 20), 7))
    assert parts == [(date(2025, 8, 1), date(2025, 8, 7)), (date(2025, 8, 8), date(2025, 8, 14)),
                     (date(2025, 8, 15), date(2025, 8, 20))]


def test_to_records_drops_repeats_and_days_outside_the_range():
    records = bn.to_records(DUMP, date(2025, 8, 22), date(2025, 10, 18))
    assert [r["issued_utc"] for r in records] == ["2025-08-22T02:32:00+00:00", "2025-10-18T23:41:00+00:00"]


def test_main_never_overwrites(tmp_path, monkeypatch):
    monkeypatch.setattr(bn, "fetch_chunk", lambda pil, lo, hi: DUMP)
    out = tmp_path / "nhc.json"
    bn.main(["--start", "2025-08-01", "--end", "2025-11-30", "--out", str(out), "--products", "TWOAT"])
    saved = json.loads(out.read_text())
    assert saved["fetched_utc"] and len(saved["products"]["TWOAT"]) == 3
    with pytest.raises(SystemExit, match="Refusing to overwrite"):
        bn.main(["--start", "2025-08-01", "--end", "2025-11-30", "--out", str(out), "--products", "TWOAT"])


def test_failed_run_resumes_from_cached_chunks(tmp_path, monkeypatch):
    calls = []

    def flaky(pil, lo, hi):
        calls.append(lo)
        if len(calls) == 2:
            raise RuntimeError("archive timed out")
        return DUMP

    monkeypatch.setattr(bn, "fetch_chunk", flaky)
    out = tmp_path / "nhc.json"
    args = ["--start", "2025-10-01", "--end", "2025-10-20", "--out", str(out), "--products", "TWOAT"]
    with pytest.raises(RuntimeError):
        bn.main(args)
    assert not out.exists()
    bn.main(args)
    assert calls == [date(2025, 10, 1), date(2025, 10, 8), date(2025, 10, 8), date(2025, 10, 15)]
    assert out.exists() and not (tmp_path / "nhc.json.parts").exists()


def test_raw_dir_builds_from_saved_responses_without_fetching(tmp_path, monkeypatch):
    def no_network(*a):
        raise AssertionError("must not fetch")

    monkeypatch.setattr(bn, "fetch_chunk", no_network)
    saved = tmp_path / "saved"
    saved.mkdir()
    half = DUMP.index("\x01", 1)
    (saved / "TWOAT_a.txt").write_text(DUMP[:half])
    (saved / "TWOAT_b.txt").write_text(DUMP[half:])
    out = tmp_path / "nhc.json"
    bn.main(["--start", "2025-08-01", "--end", "2025-11-30", "--out", str(out), "--products", "TWOAT",
             "--raw-dir", str(saved)])
    saved_json = json.loads(out.read_text())
    assert len(saved_json["products"]["TWOAT"]) == 3 and "raw-dir" in saved_json["fetched_note"]
