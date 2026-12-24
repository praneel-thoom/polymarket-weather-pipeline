{{ config(materialized='external', location='../data/marts/mart_lead_lag.parquet') }}

-- Hourly market prices joined to hourly modelled weather for each city. Weather is hourly,
-- so the windows are hourly too; nothing is interpolated. Averages are rounded so that a rebuild gives
-- the same values whatever order the threads add them up in.
with polymarket as (
    select
        market_id,
        yes_price,
        price_change_pct,
        {{ window_epoch('event_time', 3600) }} as window_ts
    from {{ ref('stg_polymarket_events') }}
),

weather as (
    select
        location_id,
        wind_speed_ms,
        pressure_msl_hpa,
        relative_humidity_pct,
        temperature_c,
        {{ window_epoch('event_time', 3600) }} as window_ts
    from {{ ref('stg_weather_forecasts') }}
),

poly_agg as (
    select
        window_ts,
        market_id,
        round(avg(yes_price), 6) as avg_yes_price,
        round(avg(price_change_pct), 6) as avg_price_change_pct,
        count(*) as tick_count
    from polymarket
    group by window_ts, market_id
),

weather_agg as (
    select
        window_ts,
        location_id,
        round(avg(wind_speed_ms), 2) as wind_speed_ms,
        round(avg(pressure_msl_hpa), 2) as pressure_msl_hpa,
        round(avg(relative_humidity_pct), 1) as relative_humidity_pct,
        round(avg(temperature_c), 2) as temperature_c,
        count(*) as weather_rows
    from weather
    group by window_ts, location_id
)

select
    p.window_ts,
    to_timestamp(p.window_ts) as window_start,
    p.market_id,
    p.avg_yes_price,
    p.avg_price_change_pct,
    p.tick_count,
    w.location_id,
    w.wind_speed_ms,
    w.pressure_msl_hpa,
    w.relative_humidity_pct,
    w.temperature_c,
    w.weather_rows
from poly_agg p
inner join weather_agg w on p.window_ts = w.window_ts
order by p.window_ts, w.location_id
