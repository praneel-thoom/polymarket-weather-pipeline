-- A price change must never compare against a price more than 65 minutes (3,900 seconds) old.
select event_time, market_id, prev_event_time
from {{ ref('stg_polymarket_events') }}
where prev_price is not null
  and event_time - prev_event_time > interval 3900 second
