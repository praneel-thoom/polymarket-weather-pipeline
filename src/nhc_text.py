"""Parse NHC text products: Tropical Weather Outlooks (TWOAT) and public advisories (TCPAT1 to TCPAT5).

Issue times come from the WMO header (``ABNT20 KNHC 182341`` means day 18, 23:41 UTC), which is
when the product was actually sent. The header has no month or year, so they are taken from the
local-time issuance line (``800 PM EDT Sat Oct 18 2025``). Atlantic local times are behind or equal
to UTC, so the UTC date is usually the local date or the day after it. Products are also sent a few
minutes before their nominal time, so one stamped ``1200 AM GMT Fri Sep 26`` can carry a header of
Sep 25 23:43: the day before is allowed too.

Do not use the scheduled synoptic hour (00, 06, 12, 18 UTC) as the issue time: outlooks go out
before it, and labelling them later would make market moves just before the outlook look like a lead.
"""
import re
from datetime import date, datetime, timedelta, timezone

WMO_HEADER = re.compile(r"\b(?:ABNT20|WTNT\d\d) K\w{3} (\d{2})(\d{2})(\d{2})\b")
LOCAL_LINE = re.compile(
    r"^\s*\d{3,4} [AP]M [A-Z]{3,4} [A-Za-z]{3} ([A-Za-z]{3}) (\d{1,2}) (\d{4})\s*$", re.MULTILINE
)
MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}
SEVEN_DAY = re.compile(r"Formation chance through 7 days\.*\s*\w+\.*\s*(?:near\s+)?(\d+)\s*percent", re.I)
STORM_ID = re.compile(r"\b(AL\d{2}\d{4})\b")
ADVISORY = re.compile(r"BULLETIN\s*\n\s*(.+?)\s+(?:Intermediate\s+|Special\s+)?Advisory Number\s+(\d+)([A-Z]?)")
MAX_WIND = re.compile(r"MAXIMUM SUSTAINED WINDS\.\.\.(\d+) MPH")

# Saffir-Simpson thresholds in mph: category -> lowest sustained wind.
CATEGORY_MPH = {1: 74, 2: 96, 3: 111, 4: 130, 5: 157}


def split_products(raw):
    """Split an archive dump into single products.

    Handles both the Iowa State ``fmt=text`` separators (\\x01 ... \\x03) and the older dumps in
    ``nhc_raw_2026.json``, where products are separated by a three-digit sequence number line.
    """
    parts = re.split(r"\x01|\x03|\n\d{3} ?\n", raw)
    return [p.strip("\n") for p in parts if WMO_HEADER.search(p)]


def issued_utc(product):
    """UTC issue time from the WMO header, with month and year from the local issuance line."""
    header = WMO_HEADER.search(product)
    local = LOCAL_LINE.search(product)
    if not header or not local:
        raise ValueError("product has no WMO header or no local issuance line")
    day, hour, minute = (int(g) for g in header.groups())
    local_date = date(int(local.group(3)), MONTHS[local.group(1).upper()], int(local.group(2)))
    for candidate in (local_date, local_date + timedelta(days=1), local_date - timedelta(days=1)):
        if candidate.day == day:
            return datetime(candidate.year, candidate.month, candidate.day, hour, minute, tzinfo=timezone.utc)
    raise ValueError(f"WMO header day {day} does not match local date {local_date}")


def parse_outlook(product):
    """One TWOAT: issue time and the 7-day formation chance of each system, in text order."""
    return {"issued_utc": issued_utc(product), "chances_7day": [int(x) for x in SEVEN_DAY.findall(product)]}


def parse_advisory(product):
    """One public advisory, or None if the product is not an Atlantic advisory bulletin."""
    storm = STORM_ID.search(product)
    adv = ADVISORY.search(product)
    wind = MAX_WIND.search(product)
    if not (storm and adv and wind):
        return None
    return {
        "storm_id": storm.group(1),
        "issued_utc": issued_utc(product),
        "headline": adv.group(1).strip(),
        "advisory": int(adv.group(2)),
        "intermediate": bool(adv.group(3)),
        "wind_mph": int(wind.group(1)),
    }


def category(wind_mph):
    """Saffir-Simpson category, 0 below hurricane strength."""
    return max((c for c, low in CATEGORY_MPH.items() if wind_mph >= low), default=0)
