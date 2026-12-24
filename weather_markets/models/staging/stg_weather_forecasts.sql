-- Hourly modelled historical conditions from the Open-Meteo archive (not forecasts).
select
    event_time,
    location_id,
    wind_speed_ms,
    wind_gust_ms,
    pressure_msl_hpa,
    relative_humidity_pct,
    temperature_c,
    source
from read_parquet('../data/raw/weather_open_meteo.parquet')
