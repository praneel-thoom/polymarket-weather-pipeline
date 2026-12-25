"""Streamlit dashboard: pick a storm, see market prices, NHC outlooks and advisories on one timeline.

Reads only committed files (see src/storm_timeline.py). Run with: make dashboard
"""
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

import storm_timeline as stl

st.set_page_config(page_title="Hurricane markets and NHC products", layout="wide")

SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
INK, INK2, OTHER, RULE = "#191919", "#666666", "#c2c2c2", "#9c9c9c"


@st.cache_data
def load():
    outlooks, advisories, events = stl.load_nhc()
    prices = stl.load_prices()
    table = stl.storm_table(stl.storms(advisories, events), prices)
    return outlooks, advisories, events, prices, table


outlooks, advisories, events, prices, table = load()
with_prices = table[table.markets > 0].reset_index(drop=True)
without = table[table.markets == 0]

st.title("Hurricane markets and NHC products, storm by storm")
r = stl.primary_result()
st.markdown(
    f"**Main result (Phase 4): no reliable lead.** Across {r['n_events']} NHC outlook rises in {r['n_clusters']} "
    "storm clusters, Polymarket storm markets did not move reliably more in the 24 hours before NHC raised "
    f"formation odds than at comparable times: {r['estimate']:+.3f} log-odds against placebo, 95% CI "
    f"[{r['ci_low']:+.3f}, {r['ci_high']:+.3f}], p = {r['p_value']:.2f} (`analysis/results/summary.csv`). "
    "This page shows single storms; it is not the test."
)

labels = [stl.label(r) for _, r in with_prices.iterrows()]
isaias = with_prices.index[with_prices.storm_id == "AL092026"]
default = int(isaias[0]) if len(isaias) else 0
choice = st.selectbox("Storm (only storms with committed price data)", labels, index=default)
storm = with_prices.iloc[labels.index(choice)]
sid = storm.storm_id

w_prices = stl.window(prices, storm)
w_outlooks = stl.window(outlooks, storm)
w_adv = stl.window(advisories[advisories.storm_id == sid], storm)
w_events = events[(events.cluster == sid) & (events.time >= storm.start) & (events.time <= storm.end)]

if sid == "AL092026":
    st.info("Isaias prompted the question, so it is **excluded from the Phase 4 test** and shown only as an example.")
if storm.partial:
    st.warning(f"Partial price coverage: prices run from {storm['first']:%b %d %H:%M} to {storm['last']:%b %d %H:%M} "
               f"UTC in a window of {storm.start:%b %d} to {storm.end:%b %d}, or have a gap over 24 hours.")

markets = w_prices.drop_duplicates("condition_id").set_index("condition_id")
highlight = st.multiselect(
    "Markets to colour (up to 8)", markets.index.tolist(), default=stl.default_highlight(w_prices, sid),
    format_func=lambda c: markets.loc[c, "question"], max_selections=8)
show_rest = st.checkbox(f"Show the other {len(markets) - len(highlight)} markets as grey lines", value=True)

fig = make_subplots(rows=3, cols=1, shared_xaxes=True, vertical_spacing=0.06, row_heights=[0.55, 0.22, 0.23],
                    subplot_titles=("Market YES price (%), markets with price data in the storm window",
                                    "NHC outlook: highest 7-day formation chance in the Atlantic (%)",
                                    f"NHC advisories for {storm['name']}: maximum sustained wind (mph)"))
if show_rest:
    for cid, g in w_prices[~w_prices.condition_id.isin(highlight)].groupby("condition_id"):
        fig.add_trace(go.Scatter(x=g.time, y=g.price * 100, mode="lines", line=dict(color=OTHER, width=1),
                                 opacity=0.6, name="other markets", legendgroup="other",
                                 showlegend=False, hovertemplate=f"{markets.loc[cid, 'question']}<br>%{{y:.1f}}%"
                                 "<extra></extra>"), row=1, col=1)
for i, cid in enumerate(highlight):
    g = w_prices[w_prices.condition_id == cid]
    q = markets.loc[cid, "question"]
    fig.add_trace(go.Scatter(x=g.time, y=g.price * 100, mode="lines", line=dict(color=SERIES[i], width=2),
                             name=q if len(q) < 70 else q[:67] + "…",
                             hovertemplate=f"{q}<br>%{{y:.1f}}%<extra></extra>"), row=1, col=1)
fig.add_trace(go.Scatter(x=w_outlooks.time, y=w_outlooks.chance_7day, mode="lines+markers", line_shape="hv",
                         line=dict(color=INK, width=2), marker=dict(size=4), showlegend=False,
                         hovertemplate="Outlook %{x|%b %d %H:%M} UTC<br>%{y}%<extra></extra>"), row=2, col=1)
fig.add_trace(go.Scatter(x=w_adv.time, y=w_adv.wind_mph, mode="lines+markers", line=dict(color=INK, width=1),
                         marker=dict(size=8, color=INK), showlegend=False,
                         customdata=w_adv[["advisory", "headline"]],
                         hovertemplate="Advisory %{customdata[0]}: %{customdata[1]}<br>%{y} mph<extra></extra>"),
              row=3, col=1)
fig.add_hline(y=74, line=dict(color=RULE, width=1, dash="dot"), row=3, col=1,
              annotation_text="hurricane (74 mph)", annotation_font_color=INK2, annotation_position="top right")

marks = {"outlook_rise": ("dash", "NHC outlook rise (METHOD.md)"), "first_advisory": ("solid", "first advisory"),
         "strengthen": ("dot", "category rises")}
for kind, (dash, text) in marks.items():
    times = w_events[w_events.kind == kind].time
    for t in times:
        for row in (1, 2, 3):
            fig.add_vline(x=t, line=dict(color=RULE, width=1, dash=dash), row=row, col=1)
    if len(times):   # legend key for the vertical lines
        fig.add_trace(go.Scatter(x=[None], y=[None], mode="lines", line=dict(color=RULE, width=1, dash=dash),
                                 name=f"vertical line: {text}"), row=1, col=1)

fig.update_yaxes(range=[0, 100], row=2, col=1)
fig.update_yaxes(rangemode="tozero", row=3, col=1)
fig.update_xaxes(range=[storm.start, storm.end])
fig.update_layout(height=820, hovermode="closest", legend=dict(orientation="h", y=-0.08, font=dict(color=INK2)),
                  margin=dict(t=40, l=55, r=10, b=10))
fig.update_annotations(font_size=12)
st.plotly_chart(fig, width="stretch")

st.caption(
    "Prices: `data/reference/prices_30min.parquet` (half-hourly, from Sep 25 2026) and "
    "`data/raw/bronze_polymarket_events.parquet` (the Cat 5 US landfall market only, May 23 to Aug 18 2026). "
    "Markets shown are those with price data in the window, which runs from 2 days before the storm's first "
    "outlook rise or first advisory to 1 day after its last advisory; this is not the Phase 4 eligibility rule, "
    "which needs trade counts these files do not have. The outlook panel is the basin-wide highest chance, so it "
    "can include other systems, and it drops once the storm has advisories, because outlooks then no longer cover "
    "it. NHC products: `data/reference/nhc_raw_2025.json` and `nhc_raw_2026.json`; event "
    "times as defined in `analysis/METHOD.md`."
)
st.caption("No committed price data for: " + ", ".join(f"{r['name']} ({r['year']})" for _, r in without.iterrows())
           + ". The 2025 prices exist only in the gitignored trades file.")

with st.expander("Data tables"):
    st.dataframe(w_events[["kind", "time"]].rename(columns={"time": "time (UTC)"}), hide_index=True)
    st.dataframe(w_adv[["time", "advisory", "headline", "wind_mph", "category"]], hide_index=True)
    st.dataframe(w_outlooks[["time", "chance_7day"]], hide_index=True)
    st.dataframe(table.drop(columns=["start", "end"]), hide_index=True)
