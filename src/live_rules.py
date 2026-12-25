"""Which open Polymarket markets the live collector tracks: Atlantic storm markets only.

Kept separate from analysis/market_rules.csv, which is a frozen Phase 4 input and must not change.
Rules apply to the question text. A market is tracked when it matches STORM and not EXCLUDE.
"""
import re

# The question has to be about storm activity, not just contain the word "hurricane".
STORM = re.compile(
    r"landfall|hurricane season|named storms?|tropical storm|tropical cyclone|hurricanes? (form|during)"
    r"|category \d|cat \d|strengthens? to a hurricane",
    re.I,
)

# Not Atlantic, or not about weather: sports teams, players, songs, and betting lines.
EXCLUDE = re.compile(
    r"pacific|hawaii|china|japan|typhoon|philippines|taiwan|korea|honshu|mexico|india|australia"
    r"|carolina hurricanes|miami hurricanes|golden hurricane|hurricane black|\bnhl\b|\bnba\b|\bnfl\b|\bcfp\b"
    r"|stanley cup|playoffs|championship|ppa tour|\bsong\b|album|spread:|o/u|\bvs\.",
    re.I,
)


def is_tracked(question):
    return bool(STORM.search(question or "")) and not EXCLUDE.search(question or "")
