"""Phase 4 event study: do Polymarket storm markets move before or after NHC products?

Implements analysis/METHOD.md, including its "Amendments before results". Every rule here
is quoted from that file; when the code and METHOD.md disagree, METHOD.md is right and the
code is a bug.

Times are integer Unix seconds (UTC) inside this module.
"""
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from nhc_text import category, parse_advisory, parse_outlook, split_products

HOUR = 3600
DAY = 24 * HOUR
WINDOW = 24 * HOUR                      # pre- and post-event window
RISE_POINTS = 20                        # outlook rise threshold
RISE_LOOKBACK = 24 * HOUR               # low taken over the previous 24 hours
EVENT_DEDUP = 24 * HOUR                 # a new rise within 24 hours of the last is not an event
STORM_MATCH = 7 * DAY                   # outlook rise -> storm whose first advisory is 0 to 7 days later
UNMATCHED_JOIN = 5 * DAY                # unmatched rises within 5 days share a cluster
ELIG_LOOKBACK = 7 * DAY                 # eligibility trades: [t0 - 8 days, t0 - 24h)
ELIG_MIN_TRADES = 3
PLACEBO_GAP = 48 * HOUR                 # placebo times at least 48 hours from any event
PLACEBO_MATCH = 30 * DAY                # placebo times within 30 days of the real event, same year
CLIP = (0.01, 0.99)
N_DRAWS = 5000
N_BOOT = 10000
N_UNIFORM = 2000                        # uniform-placebo times per year (secondary 9)
SEED = 20261224


def ts(text):
    return int(pd.Timestamp(text).timestamp())


ISAIAS_ID = "AL092026"
ISAIAS_SPAN = (ts("2026-10-04T00:00:00Z"), ts("2026-10-11T00:00:00Z"))   # [start, end)


# ----------------------------------------------------------------------------- NHC products

def load_nhc(path):
    """Outlooks [(t, highest 7-day chance)] and advisories (list of dicts) from an nhc_raw_*.json file."""
    raw = json.loads(Path(path).read_text())
    if "products" in raw:                      # written by backfill_nhc.py
        texts = {pil: [p["text"] for p in items] for pil, items in raw["products"].items()}
    else:                                      # older dump: one string per product type
        texts = {pil: split_products(blob) for pil, blob in raw.items()}
    outlooks = set()
    for text in texts["TWOAT"]:
        o = parse_outlook(text)
        outlooks.add((int(o["issued_utc"].timestamp()), max(o["chances_7day"], default=0)))
    advisories = []
    for k in range(1, 6):
        for text in texts.get(f"TCPAT{k}", []):
            a = parse_advisory(text)
            if a:
                advisories.append(dict(a, t=int(a["issued_utc"].timestamp())))
    return sorted(outlooks), advisories


def outlook_rise_events(outlooks):
    """Event times of outlook rises (METHOD.md, Events 1).

    An outlook qualifies when its chance is at least 20 points above the lowest chance among
    outlooks issued in the previous 24 hours. The event time is the first outlook after the last
    outlook at that low. A qualifying outlook whose event time is within 24 hours of the previous
    event's time is not a new event.
    """
    times = [t for t, _ in outlooks]
    events = []
    for i, (t, chance) in enumerate(outlooks):
        prior = [(tt, cc) for tt, cc in outlooks[:i] if t - RISE_LOOKBACK <= tt < t]
        if not prior:
            continue
        low = min(cc for _, cc in prior)
        if chance - low < RISE_POINTS:
            continue
        last_low = max(tt for tt, cc in prior if cc == low)
        start = next(tt for tt in times if tt > last_low)
        if events and abs(start - events[-1]) < EVENT_DEDUP:
            continue
        events.append(start)
    return events


def advisory_events(advisories):
    """First advisory per storm, and each advisory at which the storm's category first rises (Events 2, 3)."""
    by_storm = defaultdict(list)
    for a in advisories:
        by_storm[a["storm_id"]].append(a)
    rows, first = [], {}
    for storm, advs in by_storm.items():
        advs = sorted(advs, key=lambda a: a["t"])
        first[storm] = advs[0]["t"]
        rows.append({"kind": "first_advisory", "t0": advs[0]["t"], "cluster": storm})
        best = 0
        for a in advs:
            cat = category(a["wind_mph"])
            if cat > best:
                rows.append({"kind": "strengthen", "t0": a["t"], "cluster": storm, "category": cat})
                best = cat
    return rows, first


def outlook_clusters(event_times, first_advisory):
    """Storm cluster of each outlook rise (METHOD.md, Storm clusters)."""
    clusters, last_unmatched = [], None
    for t in event_times:
        matches = [(ft, s) for s, ft in first_advisory.items() if 0 <= ft - t <= STORM_MATCH]
        if matches:
            clusters.append(min(matches)[1])
            continue
        if last_unmatched and t - last_unmatched[0] <= UNMATCHED_JOIN:
            cluster = last_unmatched[1]
        else:
            cluster = "none-" + datetime.fromtimestamp(t, timezone.utc).strftime("%Y%m%d")
        last_unmatched = (t, cluster)
        clusters.append(cluster)
    return clusters


def in_isaias(t0, cluster):
    return cluster == ISAIAS_ID or ISAIAS_SPAN[0] <= t0 < ISAIAS_SPAN[1]


def build_events(nhc_paths):
    """All events of all years: year, kind, t0, cluster, isaias. Also returns every outlook time per year."""
    rows, outlook_times = [], {}
    for year, path in nhc_paths.items():
        outlooks, advisories = load_nhc(path)
        outlook_times[year] = [t for t, _ in outlooks]
        adv_rows, first = advisory_events(advisories)
        rises = outlook_rise_events(outlooks)
        rows += [{"kind": "outlook_rise", "t0": t, "cluster": c} | {"year": year}
                 for t, c in zip(rises, outlook_clusters(rises, first))]
        rows += [r | {"year": year} for r in adv_rows]
    events = pd.DataFrame(rows).sort_values(["t0", "kind"], kind="stable").reset_index(drop=True)
    events["isaias"] = [in_isaias(t, c) for t, c in zip(events.t0, events.cluster)]
    events["time"] = pd.to_datetime(events.t0, unit="s", utc=True)
    return events, outlook_times


# ----------------------------------------------------------------------------- markets and prices

class PriceBook:
    """Last-trade YES prices per market, plus raw trade times for the eligibility count."""

    def __init__(self, trades):
        self.trade_times, self.times, self.prices = {}, {}, {}
        for cid, g in trades.groupby("condition_id"):
            self.trade_times[cid] = np.sort(g["timestamp"].to_numpy(dtype=np.int64))
            # Several trades in the same second: their mean price.
            per_second = g.groupby("timestamp")["yes_price"].mean().sort_index()
            self.times[cid] = per_second.index.to_numpy(dtype=np.int64)
            self.prices[cid] = per_second.to_numpy(dtype=float)

    def price_before(self, cid, t):
        """(price, age in seconds) of the last trade strictly before t, or (nan, nan)."""
        times = self.times.get(cid)
        if times is None:
            return np.nan, np.nan
        i = np.searchsorted(times, t, side="left") - 1
        if i < 0:
            return np.nan, np.nan
        return self.prices[cid][i], t - times[i]

    def n_trades(self, cid, lo, hi):
        """Trades with lo <= time < hi."""
        times = self.trade_times.get(cid)
        if times is None:
            return 0
        return int(np.searchsorted(times, hi, side="left") - np.searchsorted(times, lo, side="left"))

    def traded_in(self, cid, lo, hi):
        return self.n_trades(cid, lo, hi) > 0


class HalfHourBook(PriceBook):
    """The half-hourly price history used as a robustness check (secondary 6)."""

    def __init__(self, prices):
        self.trade_times = {}
        self.times, self.prices = {}, {}
        for cid, g in prices.groupby("condition_id"):
            g = g.sort_values("timestamp")
            self.times[cid] = g["timestamp"].to_numpy(dtype=np.int64)
            self.prices[cid] = g["price"].to_numpy(dtype=float)


def load_rules(path):
    rules = pd.read_csv(path)
    rules = rules[rules["include"]].copy()
    rules["start_t"] = [ts(x) for x in rules["start"]]
    rules["end_t"] = [ts(x) for x in rules["end"]]
    return rules


def eligible_markets(book, rules, t0, cluster):
    """[(condition_id, direction)] eligible at t0 (METHOD.md, Eligibility), from pre-window trades only."""
    lo, hi = t0 - WINDOW - ELIG_LOOKBACK, t0 - WINDOW
    out = []
    for r in rules.itertuples():
        if r.scope != "season" and r.scope != cluster:
            continue
        if not (r.start_t < t0 - WINDOW and r.end_t > t0 + WINDOW):
            continue
        if book.n_trades(r.condition_id, lo, hi) >= ELIG_MIN_TRADES:
            out.append((r.condition_id, int(r.direction)))
    return out


# ----------------------------------------------------------------------------- measurement

def logit(p):
    p = np.clip(p, *CLIP)
    return np.log(p / (1 - p))


def market_change(book, cid, direction, t_from, t_to, measure):
    """Signed change of one market from t_from to t_to, using the last trade strictly before each time."""
    p_from, _ = book.price_before(cid, t_from)
    p_to, _ = book.price_before(cid, t_to)
    if measure == "logodds":
        return direction * (logit(p_to) - logit(p_from))
    if measure == "cents":
        return direction * 100 * (p_to - p_from)
    if measure == "abs_logodds":
        return abs(logit(p_to) - logit(p_from))
    raise ValueError(measure)


def event_value(book, markets, t0, side, window=WINDOW, measure="logodds"):
    """Mean over markets of the pre-event (t0 - w to t0) or post-event (t0 to t0 + w) move; nan if none."""
    t_from, t_to = (t0 - window, t0) if side == "pre" else (t0, t0 + window)
    values = [market_change(book, cid, d, t_from, t_to, measure) for cid, d in markets]
    values = [v for v in values if not np.isnan(v)]
    return float(np.mean(values)) if values else np.nan


def event_path(book, markets, t0, hours=range(-24, 25)):
    """Signed log-odds change from L(t0) at each hour, mean over markets."""
    out = []
    for h in hours:
        values = [market_change(book, cid, d, t0, t0 + h * HOUR, "logodds") for cid, d in markets]
        values = [v for v in values if not np.isnan(v)]
        out.append(float(np.mean(values)) if values else np.nan)
    return np.array(out)


def staleness(book, markets, t0, window=WINDOW):
    """Per event-market pair: price age in hours at t0 - w, t0, t0 + w, and whether no trade fell in the window."""
    rows = []
    for cid, _ in markets:
        ages = [book.price_before(cid, t)[1] / HOUR for t in (t0 - window, t0, t0 + window)]
        rows.append({"condition_id": cid, "age_pre_h": ages[0], "age_t0_h": ages[1], "age_post_h": ages[2],
                     "no_trade_in_window": not book.traded_in(cid, t0 - window, t0 + window)})
    return rows


def cluster_stat(values, clusters):
    """Mean over clusters of the mean over each cluster's events (nan events dropped)."""
    df = pd.DataFrame({"v": values, "c": clusters}).dropna()
    return float(df.groupby("c")["v"].mean().mean()) if len(df) else np.nan


# ----------------------------------------------------------------------------- placebo

def placebo_pool(candidate_times, all_event_times, book, rules):
    """Candidate times at least 48 hours from any event, outside the Isaias span, with an eligible market.

    Placebo times belong to no storm, so only season-scope markets can be eligible there.
    Returns {time: eligible markets}.
    """
    event_times = np.sort(np.asarray(all_event_times, dtype=np.int64))
    pool = {}
    for t in candidate_times:
        if ISAIAS_SPAN[0] <= t < ISAIAS_SPAN[1]:
            continue
        i = np.searchsorted(event_times, t)
        near = [abs(t - event_times[j]) for j in (i - 1, i) if 0 <= j < len(event_times)]
        if near and min(near) < PLACEBO_GAP:
            continue
        markets = eligible_markets(book, rules, t, cluster=None)
        if markets:
            pool[int(t)] = markets
    return pool


def uniform_times(year, n, rng):
    lo, hi = ts(f"{year}-06-01T00:00:00Z"), ts(f"{year}-12-01T00:00:00Z")
    return sorted({int(x) // 60 * 60 for x in rng.uniform(lo, hi, n)})


def matched_candidates(t0, pool_times):
    """Pool times in the same year as t0 and within 30 days of it."""
    year = datetime.fromtimestamp(t0, timezone.utc).year
    return [t for t in pool_times
            if abs(t - t0) <= PLACEBO_MATCH and datetime.fromtimestamp(t, timezone.utc).year == year]


def two_sided_p(real, draws):
    draws = np.asarray(draws)
    n = len(draws)
    upper = (1 + np.sum(draws >= real)) / (n + 1)
    lower = (1 + np.sum(draws <= real)) / (n + 1)
    return float(min(1.0, 2 * min(upper, lower)))


def bootstrap_ci(cluster_values, n=N_BOOT, seed=SEED):
    """Percentile 95% interval of the mean over clusters, resampling clusters with replacement."""
    values = np.asarray(cluster_values, dtype=float)
    rng = np.random.default_rng(seed)
    means = values[rng.integers(0, len(values), size=(n, len(values)))].mean(axis=1)
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


@dataclass
class Result:
    estimate: float          # mean over clusters of (real - expected placebo)
    ci_low: float
    ci_high: float
    p_value: float
    real_stat: float         # the statistic itself on real events
    expected_stat: float     # the same statistic on each event's expected placebo value
    draws_mean: float
    n_events: int
    n_clusters: int
    draws: np.ndarray = None  # the placebo statistics (not written to the summary table)


def test_events(real_values, clusters, t0s, pool_values, n_draws=N_DRAWS, n_boot=N_BOOT, seed=SEED):
    """Amended METHOD.md test: CI from real-minus-expected cluster differences; p from placebo draws.

    real_values, clusters, t0s: one entry per real event (nan values are dropped).
    pool_values: {placebo time: value of the same measure}.
    """
    keep = ~np.isnan(np.asarray(real_values, dtype=float))
    real = np.asarray(real_values, dtype=float)[keep]
    clusters = np.asarray(clusters)[keep]
    t0s = np.asarray(t0s)[keep]
    pool_times = [t for t, v in pool_values.items() if not np.isnan(v)]
    candidates = [matched_candidates(t, pool_times) for t in t0s]
    if any(not c for c in candidates):
        raise ValueError("an event has no placebo time in the same year within 30 days")
    expected = np.array([np.mean([pool_values[t] for t in c]) for c in candidates])

    diffs = pd.DataFrame({"d": real - expected, "c": clusters}).groupby("c")["d"].mean()
    ci = bootstrap_ci(diffs.to_numpy(), n=n_boot, seed=seed)

    rng = np.random.default_rng(seed + 1)
    cand_values = [np.array([pool_values[t] for t in c]) for c in candidates]
    codes, uniques = pd.factorize(clusters)
    counts = np.bincount(codes)
    draws = np.empty(n_draws)
    for k in range(n_draws):
        sample = np.array([v[rng.integers(len(v))] for v in cand_values])
        draws[k] = (np.bincount(codes, weights=sample) / counts).mean()
    real_stat = cluster_stat(real, clusters)
    return Result(
        estimate=float(diffs.mean()), ci_low=ci[0], ci_high=ci[1], p_value=two_sided_p(real_stat, draws),
        real_stat=real_stat, expected_stat=cluster_stat(expected, clusters), draws_mean=float(draws.mean()),
        n_events=int(len(real)), n_clusters=int(len(uniques)), draws=draws,
    )


def leave_one_out(real_values, clusters, t0s, pool_values):
    """Estimate (real minus expected, mean over clusters) with each cluster left out in turn."""
    real = np.asarray(real_values, dtype=float)
    clusters = np.asarray(clusters)
    pool_times = [t for t, v in pool_values.items() if not np.isnan(v)]
    expected = np.array([np.mean([pool_values[t] for t in matched_candidates(t, pool_times)]) for t in t0s])
    diffs = pd.DataFrame({"d": real - expected, "c": clusters}).dropna().groupby("c")["d"].mean()
    return pd.Series({c: diffs.drop(c).mean() for c in diffs.index}, name="estimate_without")


# ----------------------------------------------------------------------------- the whole analysis

def load_inputs(repo):
    repo = Path(repo)
    events, outlook_times = build_events({2025: repo / "data/reference/nhc_raw_2025.json",
                                          2026: repo / "data/reference/nhc_raw_2026.json"})
    trades = pd.read_parquet(repo / "data/reference/trades.parquet")
    rules = load_rules(repo / "analysis/market_rules.csv")
    return events, outlook_times, PriceBook(trades), rules


def run(repo, out_dir=None, n_draws=N_DRAWS, n_boot=N_BOOT):
    """Run every pre-registered analysis. Returns a dict of DataFrames; writes CSVs to out_dir if given."""
    repo = Path(repo)
    events, outlook_times, book, rules = load_inputs(repo)
    all_event_times = events.t0.tolist()
    events["markets"] = [eligible_markets(book, rules, t, c) for t, c in zip(events.t0, events.cluster)]
    events["n_markets"] = events.markets.map(len)
    test = events[~events.isaias & (events.n_markets > 0)].copy()

    pools = {
        "outlook_times": placebo_pool([t for y in outlook_times for t in outlook_times[y]], all_event_times,
                                      book, rules),
    }
    rng = np.random.default_rng(SEED + 9)
    pools["uniform"] = placebo_pool([t for y in (2025, 2026) for t in uniform_times(y, N_UNIFORM, rng)],
                                    all_event_times, book, rules)

    rows, draws_by_name = [], {}

    def analyse(name, subset, side, window=WINDOW, measure="logodds", pool="outlook_times", price_book=book,
                note=""):
        real = [event_value(price_book, m, t, side, window, measure) for m, t in zip(subset.markets, subset.t0)]
        pool_values = {t: event_value(price_book, m, t, side, window, measure) for t, m in pools[pool].items()}
        res = test_events(real, subset.cluster.to_numpy(), subset.t0.to_numpy(), pool_values, n_draws, n_boot)
        fields = {k: v for k, v in res.__dict__.items() if k != "draws"}
        rows.append({"analysis": name, "side": side, "window_h": window // HOUR, "measure": measure,
                     "placebo": pool, **fields, "note": note})
        draws_by_name[(name, side)] = res.draws
        return real, pool_values

    kinds = {k: test[test.kind == k] for k in ("outlook_rise", "first_advisory", "strengthen")}
    primary_pre, primary_pool = analyse("PRIMARY outlook_rise", kinds["outlook_rise"], "pre")
    test.loc[kinds["outlook_rise"].index, "pre_logodds"] = primary_pre
    analyse("S1 outlook_rise", kinds["outlook_rise"], "post")
    for side in ("pre", "post"):
        analyse("S2 first_advisory", kinds["first_advisory"], side)
        analyse("S3 strengthen", kinds["strengthen"], side, note="2025 only, 5 storms: descriptive")
        for year in (2025, 2026):
            sub = kinds["outlook_rise"][kinds["outlook_rise"].year == year]
            analyse(f"S4 outlook_rise {year}", sub, side)
        for kind, sub in kinds.items():
            analyse(f"S5 {kind} +-6h", sub, side, window=6 * HOUR)
            analyse(f"S8 {kind} abs", sub, side, measure="abs_logodds")
        analyse("S9 outlook_rise uniform placebo", kinds["outlook_rise"], side, pool="uniform")
        analyse("A2 outlook_rise cents", kinds["outlook_rise"], side, measure="cents")

    # Secondary 6: events from Sep 25, 2026, on trades and on half-hourly prices.
    half = pd.read_parquet(repo / "data/reference/prices_30min.parquet")
    half_book = HalfHourBook(half)
    late = ts("2026-09-25T00:00:00Z")
    pools["outlook_times_late"] = {t: m for t, m in pools["outlook_times"].items() if t >= late}
    for kind in ("outlook_rise", "first_advisory"):
        sub = kinds[kind][kinds[kind].t0 >= late]
        if len(sub) == 0:
            continue
        for side in ("pre", "post"):
            for label, pb in (("trades", book), ("half-hourly", half_book)):
                try:
                    analyse(f"S6 {kind} from Sep 25 2026 ({label})", sub, side, pool="outlook_times_late",
                            price_book=pb)
                except ValueError as error:
                    rows.append({"analysis": f"S6 {kind} from Sep 25 2026 ({label})", "side": side,
                                 "note": f"not computable: {error}"})

    summary = pd.DataFrame(rows)

    # Secondary 7: leave one cluster out (primary).
    loo = leave_one_out(primary_pre, kinds["outlook_rise"].cluster.to_numpy(), kinds["outlook_rise"].t0.to_numpy(),
                        primary_pool).rename_axis("cluster_left_out").reset_index()

    # Secondary 10: price age.
    stale_rows = []
    for e in test.itertuples():
        for r in staleness(book, e.markets, e.t0):
            stale_rows.append({"kind": e.kind, **r})
    stale = pd.DataFrame(stale_rows)
    stale_summary = stale.groupby("kind").agg(
        pairs=("condition_id", "size"), median_age_pre_h=("age_pre_h", "median"),
        median_age_t0_h=("age_t0_h", "median"), median_age_post_h=("age_post_h", "median"),
        share_no_trade_in_window=("no_trade_in_window", "mean")).reset_index()

    # Event-study paths: real events and their expected placebo path.
    hours = list(range(-24, 25))
    pool_paths = {t: event_path(book, m, t) for t, m in pools["outlook_times"].items()}
    pool_times = list(pool_paths)
    path_rows = []
    for kind, sub in kinds.items():
        real = np.array([event_path(book, m, t) for m, t in zip(sub.markets, sub.t0)])
        expected = np.array([np.nanmean([pool_paths[p] for p in matched_candidates(t, pool_times)], axis=0)
                             for t in sub.t0])
        clusters = sub.cluster.to_numpy()
        real_c = pd.DataFrame(real, index=clusters).groupby(level=0).mean()
        exp_c = pd.DataFrame(expected, index=clusters).groupby(level=0).mean()
        rng = np.random.default_rng(SEED + 2)
        idx = rng.integers(0, len(real_c), size=(2000, len(real_c)))
        boot = real_c.to_numpy()[idx].mean(axis=1)
        for j, h in enumerate(hours):
            path_rows.append({"kind": kind, "hour": h, "real": real_c[j].mean(), "expected_placebo": exp_c[j].mean(),
                              "real_ci_low": np.nanpercentile(boot[:, j], 2.5),
                              "real_ci_high": np.nanpercentile(boot[:, j], 97.5)})
    paths = pd.DataFrame(path_rows)

    # Per-cluster table for the primary.
    o = kinds["outlook_rise"].copy()
    o["pre_logodds"] = primary_pre
    pt = [t for t, v in primary_pool.items() if not np.isnan(v)]
    o["expected_placebo"] = [np.mean([primary_pool[t] for t in matched_candidates(x, pt)]) for x in o.t0]
    clusters_tbl = o.groupby("cluster").agg(events=("t0", "size"), first_event=("time", "min"),
                                            real=("pre_logodds", "mean"),
                                            expected_placebo=("expected_placebo", "mean")).reset_index()
    clusters_tbl["difference"] = clusters_tbl.real - clusters_tbl.expected_placebo

    # Isaias example (never pooled).
    isaias = events[events.isaias].copy()
    isaias["pre_logodds"] = [event_value(book, m, t, "pre") for m, t in zip(isaias.markets, isaias.t0)]
    isaias["post_logodds"] = [event_value(book, m, t, "post") for m, t in zip(isaias.markets, isaias.t0)]

    event_table = events.drop(columns=["markets"]).assign(
        in_test=lambda d: ~d.isaias & (d.n_markets > 0))
    primary_draws = draws_by_name[("PRIMARY outlook_rise", "pre")]
    draw_quantiles = pd.DataFrame({"quantile": [0.025, 0.25, 0.5, 0.75, 0.975]}).assign(
        placebo_statistic=lambda d: np.quantile(primary_draws, d["quantile"]))
    results = {"summary": summary, "primary_placebo_quantiles": draw_quantiles,
               "clusters_primary": clusters_tbl, "leave_one_out": loo,
               "staleness": stale_summary, "paths": paths, "events": event_table,
               "isaias": isaias.drop(columns=["markets"]),
               "placebo_pool_sizes": pd.DataFrame([{"pool": k, "times": len(v)} for k, v in pools.items()])}
    if out_dir:
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        for name, df in results.items():
            df.to_csv(out / f"{name}.csv", index=False, float_format="%.6g")
    results["_book"], results["_events_full"] = book, events
    results["_primary_draws"] = primary_draws
    return results
