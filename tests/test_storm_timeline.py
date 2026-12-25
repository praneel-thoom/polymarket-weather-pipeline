"""Dashboard data: storms, price coverage, and that the page uses only committed files and makes no false claims."""
from pathlib import Path

import pandas as pd
import pytest

import storm_timeline as stl

REPO = Path(__file__).resolve().parent.parent
DASHBOARD = REPO / "src" / "dashboard.py"


@pytest.fixture(scope="module")
def table():
    outlooks, advisories, events = stl.load_nhc()
    return stl.storm_table(stl.storms(advisories, events), stl.load_prices()).set_index("storm_id")


def test_storms_with_committed_prices(table):
    with_prices = set(table.index[table.markets > 0])
    assert with_prices == {"AL012026", "AL022026", "AL032026", "AL062026", "AL072026", "AL082026", "AL092026",
                           "AL102026"}
    assert (table[table.year == 2025].markets == 0).all()        # 2025 prices are only in the gitignored trades file
    assert len(table) == 23 and (table.year == 2025).sum() == 13


def test_partial_coverage_is_flagged(table):
    assert set(table.index[table.partial]) == {"AL022026", "AL062026", "AL072026"}
    assert table.loc["AL062026", "first"] == pd.Timestamp("2026-09-25", tz="UTC")   # prices_30min starts Sep 25


def test_window_runs_from_two_days_before_to_one_day_after(table):
    outlooks, advisories, events = stl.load_nhc()
    isaias = advisories[advisories.storm_id == "AL092026"]
    first_rise = events[(events.cluster == "AL092026") & (events.kind == "outlook_rise")].time.min()
    assert table.loc["AL092026", "start"] == min(first_rise, isaias.time.min()) - pd.Timedelta(days=2)
    assert table.loc["AL092026", "end"] == isaias.time.max() + pd.Timedelta(days=1)


def test_primary_result_comes_from_summary_csv():
    r = stl.primary_result()
    assert (r["n_events"], r["n_clusters"]) == (55, 29)
    assert round(r["estimate"], 3) == 0.013 and round(r["p_value"], 2) == 0.61


def test_dashboard_makes_no_eligibility_claim_and_has_no_pressure_chart():
    text = DASHBOARD.read_text()
    assert "markets with price data in the storm window" in text
    assert "this is not the Phase 4 eligibility rule" in text
    assert "pressure" not in text.lower() and "trades.parquet" not in text and "mart_" not in text


def test_dashboard_renders_every_storm():
    testing = pytest.importorskip("streamlit.testing.v1")
    at = testing.AppTest.from_file(str(DASHBOARD), default_timeout=120).run()
    assert not at.exception
    for option in at.selectbox[0].options:
        at.selectbox[0].select(option).run()
        assert not at.exception, option


def test_default_highlight_is_at_most_four_atlantic_markets(table):
    prices = stl.load_prices()
    from live_rules import is_tracked
    for sid, storm in table[table.markets > 0].iterrows():
        w = stl.window(prices, storm)
        chosen = stl.default_highlight(w, sid)
        assert 1 <= len(chosen) <= 4, sid
        questions = w.drop_duplicates("condition_id").set_index("condition_id").loc[chosen, "question"]
        assert all(is_tracked(q) for q in questions), (sid, list(questions))
    isaias = stl.default_highlight(stl.window(prices, table.loc["AL092026"]), "AL092026")
    names = [stl.short_name(q) for q in prices.drop_duplicates("condition_id").set_index("condition_id")
             .loc[isaias, "question"]]
    assert names == ["First 2026 hurricane is named Isaias", "Isaias peaks at Cat 3",
                     "Isaias hits Mississippi as a hurricane", "Isaias peaks at Cat 4"]


@pytest.mark.parametrize("question,short", [
    ("Will Isaias peak at Category 1 or weaker?", "Isaias peaks at Cat 1 or weaker"),
    ("Tropical Storm Fay strengthens to a hurricane?", "Fay becomes a hurricane"),
    ("Will any Category 4 hurricane make landfall in the US in before 2027?", "US Cat 4 landfall before 2027"),
    ("Will the first Atlantic hurricane form between October 1 and October 10, 2026?",
     "First hurricane forms Oct 1–10"),
    ("Will there be 1-3 hurricanes during the Atlantic Hurricane Season in 2026?", "1-3 Atlantic hurricanes in 2026"),
    (stl.BRONZE_QUESTION, "US Cat 5 landfall in 2026"),
])
def test_short_names(question, short):
    assert stl.short_name(question) == short


def test_short_names_of_atlantic_markets_fit_a_legend():
    from live_rules import is_tracked
    questions = pd.read_csv(REPO / "data/reference/markets.csv").question
    assert all(len(stl.short_name(q)) <= 40 for q in questions if is_tracked(q))


def test_outlook_drop_at_formation():
    outlooks, advisories, _ = stl.load_nhc()
    first = advisories[advisories.storm_id == "AL092026"].time.min()
    t, before, after = stl.outlook_drop(outlooks, first)
    assert (before, after) == (100, 0) and t > first
    assert stl.outlook_drop(outlooks, advisories[advisories.storm_id == "AL012026"].time.min()) is None


def test_dashboard_reading_guide_and_defaults():
    text = DASHBOARD.read_text()
    assert "**How to read this.**" in text
    assert 'as grey lines", value=False)' in text
