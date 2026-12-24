-- Every timestamp must land in the window that starts at or before it.
-- A cast rounds instead, so 00:40 would land in the 01:00 window.
with cases(ts, expected) as (
    values
        (timestamptz '2026-08-02 00:00:00+00', timestamptz '2026-08-02 00:00:00+00'),
        (timestamptz '2026-08-02 00:20:00+00', timestamptz '2026-08-02 00:00:00+00'),
        (timestamptz '2026-08-02 00:30:00+00', timestamptz '2026-08-02 00:00:00+00'),
        (timestamptz '2026-08-02 00:40:00+00', timestamptz '2026-08-02 00:00:00+00'),
        (timestamptz '2026-08-02 00:59:59.999+00', timestamptz '2026-08-02 00:00:00+00'),
        (timestamptz '2026-08-02 01:00:00+00', timestamptz '2026-08-02 01:00:00+00')
)
select ts, expected, {{ window_epoch('ts') }} as got
from cases
where {{ window_epoch('ts') }} <> epoch(expected)
