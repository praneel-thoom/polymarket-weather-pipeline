-- Every window starts on the hour. Which hour a tick lands in is covered by assert_window_epoch_floors.
select window_ts
from {{ ref('mart_lead_lag') }}
where window_ts % 3600 <> 0
