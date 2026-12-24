-- Bronze Polymarket history up to Aug 17 2026 (inclusive), deduplicated, with price changes.
-- A change is left null when the previous price is more than 65 minutes (3,900 seconds) old,
-- for example across the Jul 18 to Aug 1 gap, so a stale comparison is never reported as a move.
-- Why 65 and not 60: the hourly backfill prices arrive about an hour apart but a few seconds
-- either side, and a strict hour would drop 561 genuine hour-to-hour changes.
with deduped as (
    select distinct event_time, market_id, yes_price
    from read_parquet('../data/raw/bronze_polymarket_events.parquet')
    where event_time is not null
      and market_id is not null
      and event_time < timestamptz '2026-08-18 00:00:00+00'
),

lagged as (
    select
        *,
        lag(yes_price) over (partition by market_id order by event_time) as lag_price,
        lag(event_time) over (partition by market_id order by event_time) as prev_event_time
    from deduped
),

recent as (
    select
        event_time,
        market_id,
        yes_price,
        prev_event_time,
        case when event_time - prev_event_time <= interval 3900 second then lag_price end as prev_price
    from lagged
)

select
    *,
    yes_price - prev_price as price_change,
    100 * (yes_price - prev_price) / nullif(prev_price, 0) as price_change_pct,
    case
        when yes_price > prev_price then 'UP'
        when yes_price < prev_price then 'DOWN'
        when yes_price = prev_price then 'FLAT'
    end as price_direction
from recent
