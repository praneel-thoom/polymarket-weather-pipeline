"""Numbers quoted in README.md and docs/DECISIONS.md are recomputed from the committed files they cite."""
import json
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parent.parent
README = (REPO / "README.md").read_text()
DECISIONS = (REPO / "docs" / "DECISIONS.md").read_text()
SUMMARY = pd.read_csv(REPO / "analysis/results/summary.csv").set_index(["analysis", "side"])
STALE = pd.read_csv(REPO / "analysis/results/staleness.csv").set_index("kind")


def signed(x, nd=3):
    return f"{x:+.{nd}f}".replace("-", "−")


def row(analysis, side="pre"):
    return SUMMARY.loc[(analysis, side)]


def test_headline_paragraph_matches_the_primary_result():
    r = row("PRIMARY outlook_rise")
    head = README.split("\n\n")[1]
    assert head.startswith("Result: no reliable lead.")
    assert f"Across {int(r.n_events)} NHC outlook rises in {int(r.n_clusters)} storm clusters" in head
    assert f"{signed(r.estimate)} log-odds against placebo" in head
    assert f"95% CI [{signed(r.ci_low)}, {signed(r.ci_high)}], p = {r.p_value:.2f}" in head
    assert f"the median price at the event was {STALE.loc['outlook_rise', 'median_age_t0_h']:.0f} hours old" in head


@pytest.mark.parametrize("analysis,side,p_digits", [
    ("PRIMARY outlook_rise", "pre", 2), ("S1 outlook_rise", "post", 2), ("S2 first_advisory", "pre", 2),
    ("A2 outlook_rise cents", "pre", 2), ("S3 strengthen", "pre", 4)])
def test_results_table_rows(analysis, side, p_digits):
    r = row(analysis, side)
    cells = (f"| {signed(r.estimate)} | [{signed(r.ci_low)}, {signed(r.ci_high)}] | {r.p_value:.{p_digits}f} | "
             f"{int(r.n_events)} ({int(r.n_clusters)}) |")
    assert cells in README, cells


def test_staleness_numbers():
    s = STALE.loc["outlook_rise"]
    text = f"the median price was {s.median_age_t0_h:.1f} hours old, and {s.share_no_trade_in_window:.0%} of"
    assert text in README
    assert f"was {s.median_age_t0_h:.1f} hours old" in DECISIONS


def test_volume_and_row_counts():
    bronze = pd.read_parquet(REPO / "data/raw/bronze_polymarket_events.parquet")
    per_day = bronze.groupby(bronze.event_time.dt.floor("D")).size().loc["2026-08-03":"2026-08-16"]
    assert per_day.nunique() <= 2 and per_day.max() == 2862
    for doc in (README, DECISIONS):
        assert "2,862 rows a day" in doc
    prices = pd.read_parquet(REPO / "data/reference/prices_30min.parquet")
    mart = pd.read_parquet(REPO / "data/marts/mart_lead_lag.parquet")
    for n in (len(bronze), len(prices), len(mart)):
        assert f"{n:,} rows" in DECISIONS


def test_backup_and_simulation_numbers():
    b = json.loads((REPO / "docs/backup_delta_stats.json").read_text())
    bronze = b["tables"]["bronze/polymarket_events"]
    for doc in (README, DECISIONS):
        assert f"{bronze['latest_version']:,}" in doc and f"{bronze['checkpoint_files']:,}" in doc
        assert f"{bronze['checkpoint_bytes'] / 1e9:.2f} GB" in doc and f"{bronze['data_bytes'] / 1e9:.2f} GB" in doc
        assert f"{b['checkpoint_share_of_total']:.1%}" in doc and f"{b['total_bytes'] / 1e9:.1f} GB backup" in doc
    sim = json.loads((REPO / "docs/small_files_simulation.json").read_text())["scenarios"]
    base, trig = sim["baseline"]["snapshots"][-1], sim["trigger_10min"]["snapshots"][-1]
    assert f"from {base['delta_log_bytes'] / 1e6:.2f} MB to {trig['delta_log_bytes'] / 1e6:.2f} MB" in DECISIONS


def test_no_claims_of_live_nhc_or_two_weeks_unattended():
    for doc in (README, DECISIONS):
        low = doc.lower()
        assert "14 days" not in low and "two weeks" not in low
        assert "nhc is not collected live" in low or "collect nhc products live" in low
    assert "weather comparison" in README and "Untested" in README
