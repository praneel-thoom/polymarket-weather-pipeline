"""Tests for src/lead_lag.py: the rules of analysis/METHOD.md on small made-up data.

Tests that need data/reference/trades.parquet (gitignored, absent in CI) skip when it is missing.
"""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lead_lag as ll

REPO = Path(__file__).resolve().parent.parent
TRADES = REPO / "data/reference/trades.parquet"
H = ll.HOUR
T0 = ll.ts("2025-09-15T12:00:00Z")


def outlooks(*chances, step=6 * H, start=T0):
    return [(start + i * step, c) for i, c in enumerate(chances)]


# ----------------------------------------------------------------------------- events

def test_rise_is_timed_from_the_first_outlook_above_the_24_hour_low():
    o = outlooks(30, 30, 40, 50)                     # METHOD.md example
    assert ll.outlook_rise_events(o) == [o[2][0]]


def test_rise_needs_20_points_within_24_hours():
    assert ll.outlook_rise_events(outlooks(30, 40, 49)) == []
    slow = outlooks(0, 10, 20, 20, 20)               # 0 is more than 24 hours before the 20 at the end
    assert ll.outlook_rise_events(outlooks(0, 10, 20, step=13 * H)) == []
    assert ll.outlook_rise_events(slow) == [slow[1][0]]


def test_rise_uses_the_last_outlook_at_the_low():
    o = outlooks(20, 10, 10, 30)                     # low 10 last seen at o[2]; rise starts at o[3]
    assert ll.outlook_rise_events(o) == [o[3][0]]


def test_second_rise_within_24_hours_is_not_a_new_event():
    o = outlooks(0, 20, 40, 60, 80)                  # every outlook qualifies, all start at o[1]
    assert ll.outlook_rise_events(o) == [o[1][0]]
    far = outlooks(0, 20, 20, 20, 20, 20, 0, 0, 0, 0, 20)
    assert ll.outlook_rise_events(far) == [far[1][0], far[10][0]]


def adv(storm, hours, mph):
    return {"storm_id": storm, "t": T0 + hours * H, "wind_mph": mph}


def test_first_advisory_and_each_new_category():
    rows, first = ll.advisory_events([adv("AL01", 0, 35), adv("AL01", 6, 75), adv("AL01", 12, 70),
                                      adv("AL01", 18, 80), adv("AL01", 24, 115), adv("AL02", 3, 40)])
    kinds = [(r["kind"], r["cluster"], r["t0"] - T0) for r in rows]
    assert ("first_advisory", "AL01", 0) in kinds and ("first_advisory", "AL02", 3 * H) in kinds
    strengthen = [(r["t0"] - T0) // H for r in rows if r["kind"] == "strengthen"]
    assert strengthen == [6, 24]                      # 75 mph -> cat 1; dip and back to cat 1 is not new; 115 -> cat 3
    assert first == {"AL01": T0, "AL02": T0 + 3 * H}


def test_outlook_clusters_match_storms_or_join_nearby_unmatched_rises():
    first = {"AL05": T0 + 3 * ll.DAY}
    times = [T0, T0 + 20 * ll.DAY, T0 + 24 * ll.DAY, T0 + 30 * ll.DAY]
    clusters = ll.outlook_clusters(times, first)
    assert clusters[0] == "AL05"
    assert clusters[1] == clusters[2] != clusters[3]  # 4 days apart join; 6 days apart do not
    assert ll.outlook_clusters([T0 + 4 * ll.DAY], first)[0].startswith("none-")  # advisory before the rise


def test_isaias_exclusion():
    assert ll.in_isaias(ll.ts("2026-09-01T00:00:00Z"), "AL092026")
    assert ll.in_isaias(ll.ts("2026-10-04T00:00:00Z"), "none-x")
    assert not ll.in_isaias(ll.ts("2026-10-11T00:00:00Z"), "none-x")


def test_event_counts_match_the_pre_registered_table():
    events, _ = ll.build_events({2025: REPO / "data/reference/nhc_raw_2025.json",
                                 2026: REPO / "data/reference/nhc_raw_2026.json"})
    t = events[~events.isaias]
    counts = t.groupby(["kind", "year"]).size().to_dict()
    assert counts == {("first_advisory", 2025): 13, ("first_advisory", 2026): 9, ("outlook_rise", 2025): 32,
                      ("outlook_rise", 2026): 23, ("strengthen", 2025): 19}
    assert t.groupby("kind").cluster.nunique().to_dict() == {"first_advisory": 22, "outlook_rise": 29,
                                                            "strengthen": 5}
    assert events.isaias.sum() == 7


# ----------------------------------------------------------------------------- prices and eligibility

def book(rows):
    """rows: (condition_id, seconds after T0, yes_price)."""
    df = pd.DataFrame(rows, columns=["condition_id", "dt", "yes_price"])
    df["timestamp"] = T0 + df.pop("dt")
    return ll.PriceBook(df)


def test_price_is_the_last_trade_strictly_before():
    b = book([("m", -10, 0.2), ("m", 0, 0.9), ("m", 5, 0.5)])
    assert b.price_before("m", T0) == (0.2, 10)       # the trade at exactly T0 is not used
    assert b.price_before("m", T0 - 11)[0] is np.nan or np.isnan(b.price_before("m", T0 - 11)[0])


def test_trades_in_the_same_second_are_averaged():
    b = book([("m", -10, 0.2), ("m", -10, 0.4)])
    assert b.price_before("m", T0)[0] == pytest.approx(0.3)


RULES = pd.DataFrame([
    {"condition_id": "season", "scope": "season", "direction": 1, "start_t": T0 - 60 * ll.DAY,
     "end_t": T0 + 60 * ll.DAY},
    {"condition_id": "storm", "scope": "AL05", "direction": -1, "start_t": T0 - 60 * ll.DAY,
     "end_t": T0 + 60 * ll.DAY},
    {"condition_id": "ends", "scope": "season", "direction": 1, "start_t": T0 - 60 * ll.DAY, "end_t": T0 + 20 * H},
    {"condition_id": "new", "scope": "season", "direction": 1, "start_t": T0 - 23 * H, "end_t": T0 + 60 * ll.DAY},
])


def pre_window_trades(cid, n, hours_before=30):
    return [(cid, -hours_before * H - i * 60, 0.5) for i in range(n)]


def test_eligibility_uses_only_trades_before_the_pre_event_window():
    rows = (pre_window_trades("season", 3) + pre_window_trades("storm", 3) + pre_window_trades("ends", 3)
            + pre_window_trades("new", 3, hours_before=23 - 0.1))
    b = book(rows + [("season", -2 * H, 0.6)] * 10)
    assert ll.eligible_markets(b, RULES, T0, "AL05") == [("season", 1), ("storm", -1)]
    assert ll.eligible_markets(b, RULES, T0, "AL06") == [("season", 1)]   # scope
    two = book(pre_window_trades("season", 2) + [("season", -12 * H, 0.5)] * 50)   # window trades do not count
    assert ll.eligible_markets(two, RULES, T0, None) == []
    old = book([("season", -9 * ll.DAY, 0.5)] * 5)   # older than 8 days
    assert ll.eligible_markets(old, RULES, T0, None) == []


def test_moves_are_signed_clipped_and_never_use_trades_after_their_end_time():
    b = book([("m", -30 * H, 0.5), ("m", -1 * H, 0.75), ("m", 2 * H, 0.995)])
    assert ll.event_value(b, [("m", 1)], T0, "pre") == pytest.approx(np.log(3))
    assert ll.event_value(b, [("m", -1)], T0, "pre") == pytest.approx(-np.log(3))
    assert ll.event_value(b, [("m", 1)], T0, "post") == pytest.approx(np.log(99) - np.log(3))   # 0.995 -> 0.99
    assert ll.event_value(b, [("m", 1)], T0, "pre", measure="cents") == pytest.approx(25)
    assert ll.event_value(b, [("m", -1)], T0, "pre", measure="abs_logodds") == pytest.approx(np.log(3))
    later = book([("m", -30 * H, 0.5), ("m", -1 * H, 0.75), ("m", 2 * H, 0.1), ("m", 30 * H, 0.9)])
    assert ll.event_value(later, [("m", 1)], T0, "pre") == ll.event_value(b, [("m", 1)], T0, "pre")


def test_no_trade_in_the_window_means_no_move():
    b = book([("m", -30 * H, 0.4)])
    assert ll.event_value(b, [("m", 1)], T0, "pre") == 0
    assert ll.staleness(b, [("m", 1)], T0)[0]["no_trade_in_window"]


def test_event_path_is_zero_at_the_event():
    b = book([("m", -30 * H, 0.5), ("m", -1 * H, 0.75)])
    path = ll.event_path(b, [("m", 1)], T0)
    assert path[24] == 0 and path[0] == pytest.approx(-np.log(3))


# ----------------------------------------------------------------------------- statistics

def test_cluster_stat_weights_clusters_equally():
    assert ll.cluster_stat([1, 1, 1, 4], ["a", "a", "a", "b"]) == pytest.approx(2.5)


def test_matched_candidates_same_year_within_30_days():
    t = ll.ts("2025-11-20T00:00:00Z")
    pool = [ll.ts("2025-10-21T00:00:00Z"), ll.ts("2025-10-20T00:00:00Z"), ll.ts("2026-06-01T00:00:00Z")]
    assert ll.matched_candidates(t, pool) == [pool[0]]


def test_two_sided_p():
    draws = np.arange(1000)
    assert ll.two_sided_p(10_000, draws) == pytest.approx(2 / 1001)
    assert ll.two_sided_p(499.5, draws) == 1.0


def test_bootstrap_ci_of_identical_clusters_is_a_point():
    assert ll.bootstrap_ci([0.3] * 10, n=200) == pytest.approx((0.3, 0.3))


def test_test_events_uses_real_minus_expected_placebo_per_cluster():
    t = ll.ts("2025-09-01T00:00:00Z")
    pool = {t + d * ll.DAY: v for d, v in [(-10, 0.0), (10, 0.2), (40, 5.0)]}   # 40 days away: unused
    res = ll.test_events([1.1, 0.1, 0.5], ["a", "a", "b"], [t, t, t], pool, n_draws=200, n_boot=200)
    # expected placebo is 0.1 for every event; clusters a: (1.0 + 0.0) / 2 = 0.5, b: 0.4
    assert res.estimate == pytest.approx(0.45)
    assert res.expected_stat == pytest.approx(0.1)
    assert res.real_stat == pytest.approx((0.6 + 0.5) / 2)
    assert 0.4 - 1e-9 <= res.ci_low <= res.ci_high <= 0.5 + 1e-9
    assert res.n_clusters == 2 and res.n_events == 3


def test_test_events_refuses_an_event_without_placebo_times():
    with pytest.raises(ValueError):
        ll.test_events([1.0], ["a"], [T0], {T0 + 400 * ll.DAY: 0.0}, n_draws=10, n_boot=10)


def test_placebo_pool_keeps_48_hours_from_events_and_out_of_the_isaias_span():
    b = book(pre_window_trades("season", 3, hours_before=30) + pre_window_trades("season", 3, hours_before=80))
    rules = RULES[RULES.condition_id == "season"]
    pool = ll.placebo_pool([T0, T0 - 50 * H + 0], [T0 + 47 * H], b, rules)
    assert list(pool) == [T0 - 50 * H]
    isaias = ll.ts("2026-10-05T00:00:00Z")
    assert ll.placebo_pool([isaias], [], b, rules) == {}


# ----------------------------------------------------------------------------- with the real trades file

needs_trades = pytest.mark.skipif(not TRADES.exists(), reason="data/reference/trades.parquet is gitignored")


@needs_trades
def test_every_test_event_has_an_eligible_market():
    events, _, b, rules = ll.load_inputs(REPO)
    test = events[~events.isaias]
    n = [len(ll.eligible_markets(b, rules, t, c)) for t, c in zip(test.t0, test.cluster)]
    assert min(n) >= 1
