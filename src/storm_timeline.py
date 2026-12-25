"""Storm timelines for the dashboard, built only from files committed to the repo.

Prices: data/reference/prices_30min.parquet (half-hourly, Sep 25 to Dec 24 2026, 90 markets) and
data/raw/bronze_polymarket_events.parquet (the Cat 5 US landfall market, May 23 to Aug 18 2026).
NHC: data/reference/nhc_raw_2025.json and nhc_raw_2026.json, parsed by lead_lag / nhc_text.
Market questions: data/reference/markets.csv and markets_2025.csv.

The markets shown for a storm are simply those with price data in its window. This is NOT the
Phase 4 eligibility rule, which needs trade counts that the committed price files do not have.
The 2025 storms have no committed prices (their prices exist only in the gitignored trades file).
"""
import re
from pathlib import Path

import pandas as pd

import lead_lag as ll
from live_rules import is_tracked

REPO = Path(__file__).resolve().parent.parent
NHC = {2025: REPO / "data/reference/nhc_raw_2025.json", 2026: REPO / "data/reference/nhc_raw_2026.json"}
PRICES_30MIN = REPO / "data/reference/prices_30min.parquet"
BRONZE = REPO / "data/raw/bronze_polymarket_events.parquet"
MARKETS = [REPO / "data/reference/markets.csv", REPO / "data/reference/markets_2025.csv"]
RULES = REPO / "analysis/market_rules.csv"
SUMMARY = REPO / "analysis/results/summary.csv"

BEFORE = pd.Timedelta(days=2)     # window: 2 days before the first outlook rise or first advisory
AFTER = pd.Timedelta(days=1)      # ... to 1 day after the last advisory
GAP = pd.Timedelta(hours=24)      # a longer gap between prices, or a missing edge, marks the window partial
BRONZE_QUESTION = "Will a Category 5 hurricane make landfall in the US in 2026? (bronze history)"


def utc(seconds):
    return pd.to_datetime(seconds, unit="s", utc=True)


def load_nhc():
    """Outlooks (year, time, highest 7-day chance), advisories, and events, both years."""
    outlooks, advisories = [], []
    for year, path in NHC.items():
        outs, advs = ll.load_nhc(path)
        outlooks += [{"year": year, "time": utc(t), "chance_7day": c} for t, c in outs]
        advisories += [dict(a, year=year, time=utc(a["t"])) for a in advs]
    events, _ = ll.build_events(NHC)
    outlooks = pd.DataFrame(outlooks).sort_values("time", ignore_index=True)
    advisories = pd.DataFrame(advisories).sort_values("time", ignore_index=True)
    advisories["category"] = advisories.wind_mph.map(ll.category)
    return outlooks, advisories, events


def storms(advisories, events):
    """One row per storm with an advisory: id, name, year, peak wind, timeline window."""
    rows = []
    for sid, g in advisories.groupby("storm_id"):
        rises = events[(events.cluster == sid) & (events.kind == "outlook_rise")].time
        start = min([g.time.min(), *rises]) - BEFORE
        rows.append({"storm_id": sid, "name": g.headline.iloc[-1].split()[-1], "year": int(g.year.iloc[0]),
                     "peak_wind_mph": int(g.wind_mph.max()), "start": start, "end": g.time.max() + AFTER})
    return pd.DataFrame(rows).sort_values(["year", "storm_id"], ignore_index=True)


def load_prices():
    """Both committed price files as one long table: source, condition_id, question, scope, time, price."""
    questions = pd.concat([pd.read_csv(p, usecols=["condition_id", "question", "volume"]) for p in MARKETS])
    questions = questions.drop_duplicates("condition_id")
    scope = pd.read_csv(RULES, usecols=["condition_id", "scope"])
    p30 = pd.read_parquet(PRICES_30MIN, columns=["condition_id", "ts", "price"]).rename(columns={"ts": "time"})
    p30 = p30.merge(questions, on="condition_id", how="left").merge(scope, on="condition_id", how="left")
    p30["source"] = "prices_30min"
    bronze = pd.read_parquet(BRONZE, columns=["market_id", "event_time", "yes_price"])
    bronze = bronze.rename(columns={"market_id": "condition_id", "event_time": "time", "yes_price": "price"})
    bronze = bronze.assign(question=BRONZE_QUESTION, scope="season", source="bronze", volume=float("nan"))
    out = pd.concat([p30, bronze], ignore_index=True)
    return out.dropna(subset=["price"]).sort_values("time", ignore_index=True)


def coverage(storm, prices):
    """Price coverage of one storm window: markets, points, sources, first/last price, partial flag."""
    w = prices[(prices.time >= storm.start) & (prices.time <= storm.end)]
    if w.empty:
        return {"markets": 0, "points": 0, "sources": "", "first": pd.NaT, "last": pd.NaT, "partial": False}
    times = w.time.drop_duplicates().sort_values()
    partial = (times.iloc[0] - storm.start > GAP or storm.end - times.iloc[-1] > GAP
               or times.diff().max() > GAP)
    return {"markets": w.condition_id.nunique(), "points": len(w), "sources": ", ".join(sorted(w.source.unique())),
            "first": times.iloc[0], "last": times.iloc[-1], "partial": bool(partial)}


def storm_table(storm_rows, prices):
    """Every storm with its price coverage."""
    cov = pd.DataFrame([coverage(s, prices) for s in storm_rows.itertuples()])
    return pd.concat([storm_rows, cov], axis=1)


def label(row):
    n = row["markets"]
    text = f"{row['name']} ({row['year']}, {row['storm_id']}) · {n} market{'' if n == 1 else 's'}"
    return text + (" · partial price coverage" if row["partial"] else "")


def window(frame, storm, column="time"):
    return frame[(frame[column] >= storm["start"]) & (frame[column] <= storm["end"])]


def default_highlight(window_prices, storm_id, n=4):
    """Markets to colour by default (at most n): this storm's own markets, else Atlantic storm markets
    (live_rules.is_tracked), most total volume in markets.csv first."""
    markets = window_prices.drop_duplicates("condition_id")
    own = markets[markets.scope == storm_id]
    pool = own if not own.empty else markets[markets.question.map(lambda q: is_tracked(str(q)))]
    if pool.empty:
        pool = markets
    return pool.sort_values("volume", ascending=False, na_position="last").condition_id.tolist()[:n]


SHORT = [
    (r"^Will the name of the first hurricane in the Atlantic for the (\d{4}) Hurricane Season be (\w+)\?$",
     r"First \1 hurricane is named \2"),
    (r"^Will (\w+) peak at Category (.+)\?$", r"\1 peaks at Cat \2"),
    (r"^Will (\w+) make landfall in (.+) as a hurricane\?$", r"\1 hits \2 as a hurricane"),
    (r"^Tropical Storm (\w+) strengthens to a hurricane\?$", r"\1 becomes a hurricane"),
    (r"^Will any Category (\d) hurricane make landfall in the US (?:in )?before (\d{4})\?$",
     r"US Cat \1 landfall before \2"),
    (r"^Will a Category (\d) hurricane make landfall in the US in (\d{4})\?.*$", r"US Cat \1 landfall in \2"),
    (r"^Will there be (\S+) hurricanes during the Atlantic Hurricane Season in (\d{4})\?$",
     r"\1 Atlantic hurricanes in \2"),
    (r"^Will there be no hurricane in the Atlantic for the (\d{4}) Hurricane Season\?$",
     r"No Atlantic hurricane in \1"),
    (r"^Will (\d+) or more hurricanes make landfall in the US in (\d{4})\?$", r"\1+ US hurricane landfalls in \2"),
    (r"^Will a hurricane make landfall in (.+) (?:by|before) .*\?$", r"Hurricane landfall in \1"),
    (r"^Will no (?:Atlantic )?hurricane form in (\w{3})\w* (\d{4})\?$", r"No hurricane forms in \1 \2"),
    (r"^Will no (?:Atlantic )?hurricane form by (\w{3})\w* (\d+), (\d{4})\?$", r"No hurricane by \1 \2, \3"),
    (r"^Will the first Atlantic hurricane form between (\w{3})\w* (\d+) and \w+ (\d+), \d{4}\?$",
     r"First hurricane forms \1 \2–\3"),
    (r"^Will the next hurricane form between (\w{3})\w* (\d+) and \w+ (\d+), \d{4}\?$",
     r"Next hurricane forms \1 \2–\3"),
]


def short_name(question, limit=40):
    """A short plain name for a market question, for legends."""
    q = str(question).strip()
    for pattern, repl in SHORT:
        if re.match(pattern, q):
            return re.sub(pattern, repl, q)
    q = re.sub(r"^Will (the )?", "", q).rstrip("?")
    return q if len(q) <= limit else q[: limit - 1].rstrip() + "…"


def outlook_drop(outlooks, first_advisory):
    """(time, before, after) if the basin-wide outlook chance falls at the storm's first advisory, else None.

    Once a storm has advisories, NHC outlooks no longer cover it, so the highest chance usually drops.
    """
    before = outlooks[outlooks.time <= first_advisory]
    after = outlooks[outlooks.time > first_advisory]
    if before.empty or after.empty:
        return None
    b, a = before.chance_7day.iloc[-1], after.chance_7day.iloc[0]
    return (after.time.iloc[0], int(b), int(a)) if a < b else None


def primary_result():
    """The pre-registered primary result, as written by src/lead_lag.py."""
    row = pd.read_csv(SUMMARY).query("analysis == 'PRIMARY outlook_rise' and side == 'pre'").iloc[0]
    return {"estimate": row.estimate, "ci_low": row.ci_low, "ci_high": row.ci_high, "p_value": row.p_value,
            "n_events": int(row.n_events), "n_clusters": int(row.n_clusters)}
