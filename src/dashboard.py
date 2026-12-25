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
markets["short"] = markets.question.map(stl.short_name)
highlight = st.multiselect(
    "Markets to colour", markets.index.tolist(), default=stl.default_highlight(w_prices, sid),
    format_func=lambda c: markets.loc[c, "short"], max_selections=8,
    help="By default, up to 4 of this storm's own markets (or, if it has none, Atlantic storm markets) with the "
         "most trading volume. Hover a line for the full question.")
show_rest = st.checkbox(f"Also show the other {len(markets) - len(highlight)} markets as grey lines", value=False)

st.markdown(
    "**How to read this.** The top panel shows the price traders put on each market (the chance, in %, that it "
    "resolves YES); the two panels below show what NHC published: its outlook's chance that a storm forms, and "
    "this storm's wind speed in each advisory. A line moving before a vertical line does not show the market knew "
    f"first: prices move for many reasons, and the study across {r['n_clusters']} storm clusters found no reliable "
    "lead."
)

fig = make_subplots(rows=3, cols=1, shared_xaxes=True, vertical_spacing=0.07, row_heights=[0.52, 0.24, 0.24],
                    subplot_titles=("",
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
    fig.add_trace(go.Scatter(x=g.time, y=g.price * 100, mode="lines", line=dict(color=SERIES[i], width=2),
                             name=markets.loc[cid, "short"],
                             hovertemplate=f"{markets.loc[cid, 'question']}<br>%{{y:.1f}}%<extra></extra>"),
                  row=1, col=1)
fig.add_trace(go.Scatter(x=w_outlooks.time, y=w_outlooks.chance_7day, mode="lines+markers", line_shape="hv",
                         line=dict(color=INK, width=2), marker=dict(size=4), showlegend=False,
                         hovertemplate="Outlook %{x|%b %d %H:%M} UTC<br>%{y}%<extra></extra>"), row=2, col=1)
fig.add_trace(go.Scatter(x=w_adv.time, y=w_adv.wind_mph, mode="lines+markers", line=dict(color=INK, width=1),
                         marker=dict(size=8, color=INK), showlegend=False,
                         customdata=w_adv[["advisory", "headline"]],
                         hovertemplate="Advisory %{customdata[0]}: %{customdata[1]}<br>%{y} mph<extra></extra>"),
              row=3, col=1)
fig.add_hline(y=74, line=dict(color=RULE, width=1, dash="dot"), row=3, col=1,
              annotation_text="hurricane strength (74 mph)", annotation_font_color=INK2,
              annotation_position="bottom right")

# Vertical lines, each labelled in the panel it belongs to: outlook rises in the outlook panel,
# the first advisory and category rises in the advisory panel. Close labels are staggered.
span = storm.end - storm.start
last_label = {}
for e in w_events.sort_values("time").itertuples():
    if e.kind == "outlook_rise":
        dash, text, row = "dash", "Outlook rise", 2
    elif e.kind == "first_advisory":
        dash, text, row = "solid", "First advisory", 3
    else:
        dash, text, row = "dot", f"Cat {int(e.category)}", 3
    for r in (1, 2, 3):
        fig.add_vline(x=e.time, line=dict(color=RULE, width=1, dash=dash), row=r, col=1)
    prev = last_label.get(row)
    shift = -16 if prev is not None and prev[1] == 0 and e.time - prev[0] < span * 0.09 else 0
    last_label[row] = (e.time, shift)
    fig.add_annotation(x=e.time, y=1, yref=f"y{row} domain", text=text, showarrow=False, xanchor="left",
                       yanchor="top", xshift=3, yshift=shift, font=dict(size=11, color=INK2),
                       bgcolor="rgba(255,255,255,0.9)")

first_adv = w_adv.time.min() if len(w_adv) else None
drop = stl.outlook_drop(outlooks, first_adv) if first_adv is not None else None
if drop and storm.start <= drop[0] <= storm.end:
    t, before, after = drop
    fig.add_annotation(x=t, y=after, xref="x2", yref="y2", text=f"Drops {before}% → {after}%: {storm['name']} has "
                       "formed, so outlooks stop covering it", showarrow=True, arrowhead=2, arrowcolor=INK2,
                       ax=40, ay=-45, xanchor="left", font=dict(size=11, color=INK), bgcolor="rgba(255,255,255,0.85)")

fig.update_yaxes(title_text="YES price (%)", title_font=dict(color=INK2, size=12), row=1, col=1)
# Headroom above the data in both NHC panels, so the line labels sit in empty space.
fig.update_yaxes(range=[0, 135], tickvals=[0, 50, 100], row=2, col=1)
wind_top = max(float(w_adv.wind_mph.max()) if len(w_adv) else 0, 74)
fig.update_yaxes(range=[0, wind_top * 1.4], row=3, col=1)
fig.update_xaxes(range=[storm.start, storm.end])
fig.update_layout(height=860, hovermode="closest",
                  legend=dict(orientation="h", x=0, xanchor="left", y=1.01, yanchor="bottom",
                              font=dict(color=INK, size=12), title=dict(text="Market prices:  ")),
                  margin=dict(t=70, l=60, r=10, b=10))
st.plotly_chart(fig, width="stretch")

st.caption(
    "Prices: `data/reference/prices_30min.parquet` (half-hourly, from Sep 25 2026) and "
    "`data/raw/bronze_polymarket_events.parquet` (the Cat 5 US landfall market only, May 23 to Aug 18 2026). The "
    "markets you can pick are markets with price data in the storm window, which runs from 2 days before the "
    "storm's first outlook rise or first advisory to 1 day after its last advisory; "
    "this is not the Phase 4 eligibility rule, which needs trade counts these files do not have. "
    "The outlook panel is the basin-wide "
    "highest chance, so it can include other systems, and it drops once the storm has advisories, because outlooks "
    "then no longer cover it. NHC products: `data/reference/nhc_raw_2025.json` and `nhc_raw_2026.json`; event times"
    " as defined in `analysis/METHOD.md`."
)
st.caption("No committed price data for: " + ", ".join(f"{r['name']} ({r['year']})" for _, r in without.iterrows())
           + ". The 2025 prices exist only in the gitignored trades file.")

with st.expander("Data tables"):
    st.dataframe(w_events[["kind", "time"]].rename(columns={"time": "time (UTC)"}), hide_index=True)
    st.dataframe(w_adv[["time", "advisory", "headline", "wind_mph", "category"]], hide_index=True)
    st.dataframe(w_outlooks[["time", "chance_7day"]], hide_index=True)
    st.dataframe(table.drop(columns=["start", "end"]), hide_index=True)
