import pathlib

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

MARTS_DIR = pathlib.Path(__file__).parent.parent / "data" / "marts"
GAP = pd.Timedelta(hours=24)  # shade breaks in market data longer than this

st.set_page_config(page_title="Hurricane Market Signal Pipeline", layout="wide")
st.title("Hurricane Prediction Market vs Weather Signal Dashboard")
st.caption("Polymarket Cat 5 Hurricane US Landfall odds alongside atmospheric pressure")
st.info(
    "Hourly market prices from the bronze history (May 23 to Aug 17 2026), joined to hourly modelled "
    "historical conditions for each city. Built by the dbt marts. Live streaming is paused."
)


@st.cache_data(ttl=3600)
def load_marts():
    con = duckdb.connect()
    lead_lag = con.execute(f"""
        SELECT window_ts, location_id, avg_yes_price, tick_count, pressure_msl_hpa
        FROM read_parquet('{MARTS_DIR}/mart_lead_lag.parquet')
        ORDER BY window_ts
    """).df()
    moves = con.execute(f"""
        SELECT market_id, price_direction, move_count, avg_abs_change_pct, max_abs_change_pct
        FROM read_parquet('{MARTS_DIR}/mart_signal_accuracy.parquet')
        ORDER BY move_count DESC
    """).df()
    con.close()
    lead_lag["ts"] = pd.to_datetime(lead_lag["window_ts"], unit="s", utc=True)
    return lead_lag, moves


def with_breaks(df, column):
    """Insert empty points where hours are missing, so lines do not bridge gaps."""
    full = pd.date_range(df["ts"].min(), df["ts"].max(), freq="h")
    return df.set_index("ts")[[column]].reindex(full).rename_axis("ts").reset_index()


lead_lag, moves = load_marts()

location = st.selectbox("Select Location", ["miami", "houston", "new_orleans"], index=0,
                        format_func=lambda x: x.replace("_", " ").title())
city = lead_lag[lead_lag["location_id"] == location].sort_values("ts")

latest, previous = city.iloc[-1], city.iloc[-2]
col1, col2, col3 = st.columns(3)
col1.metric("Latest Yes Price", f"{latest['avg_yes_price']:.1%}",
            f"{latest['avg_yes_price'] - previous['avg_yes_price']:+.1%}")
col2.metric("Latest Pressure", f"{latest['pressure_msl_hpa']:.1f} hPa",
            f"{latest['pressure_msl_hpa'] - previous['pressure_msl_hpa']:+.1f}")
col3.metric("Data Range", f"{city['ts'].iloc[0].strftime('%b %d')} to {city['ts'].iloc[-1].strftime('%b %d')}")

name = location.replace("_", " ").title()
price = with_breaks(city, "avg_yes_price")
pressure = with_breaks(city, "pressure_msl_hpa")

fig = make_subplots(specs=[[{"secondary_y": True}]])
fig.add_trace(
    go.Scatter(x=price["ts"], y=price["avg_yes_price"], name="Yes Price (Cat 5 Landfall)",
               line=dict(color="orange", width=2), connectgaps=False,
               hovertemplate="%{x}<br>Price: %{y:.1%}<extra></extra>"),
    secondary_y=False,
)
fig.add_trace(
    go.Scatter(x=pressure["ts"], y=pressure["pressure_msl_hpa"], name=f"{name} Pressure (hPa)",
               line=dict(color="steelblue", width=2), connectgaps=False,
               hovertemplate="%{x}<br>Pressure: %{y:.1f} hPa<extra></extra>"),
    secondary_y=True,
)
breaks = city["ts"].diff()
for end in city.loc[breaks > GAP, "ts"]:
    start = city.loc[city["ts"] < end, "ts"].iloc[-1]
    fig.add_vrect(x0=start, x1=end, fillcolor="red", opacity=0.08, line_width=0)
    fig.add_annotation(x=start + (end - start) / 2, y=1, yref="paper", text="No market data",
                       showarrow=False, font=dict(size=11, color="gray"), yanchor="top")
fig.update_layout(
    title=f"Polymarket Hurricane Odds and {name} Atmospheric Pressure (hourly)",
    xaxis_title="Date", height=500, legend=dict(x=0, y=1), hovermode="x unified",
)
fig.update_yaxes(title_text="Market Probability", tickformat=".0%", secondary_y=False)
fig.update_yaxes(title_text="Pressure (hPa)", secondary_y=True)
st.plotly_chart(fig, width="stretch")

st.subheader("Price moves over 5%")
st.caption("Change from the previous price, left out when that price is more than 65 minutes old. "
           "Hourly backfill changes (before Jul 17) and 30-second live changes are counted together.")
st.dataframe(moves, hide_index=True, width="stretch")

if st.button("Refresh Now"):
    st.cache_data.clear()
    st.rerun()

st.caption(
    "Weather data by [Open-Meteo.com](https://open-meteo.com/), licensed under "
    "[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). "
    "Changes: selected variables and cities, renamed columns, requested in m/s; values otherwise unmodified. "
    "These are modelled historical conditions, not forecasts."
)
