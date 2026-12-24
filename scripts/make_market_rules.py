"""Write analysis/market_rules.csv: which markets the event study uses, and their expected direction.

Rules are applied to the question text only, never to prices or trades, and were fixed before any
result was computed (see analysis/METHOD.md). The first matching rule wins.

direction +1: YES should get more likely when Atlantic storm risk rises; -1: less likely.
scope: "season" (used for every event while open) or a storm id (used only for that storm's events).

    python scripts/make_market_rules.py
"""
import csv
import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SOURCES = [REPO / "data/reference/markets.csv", REPO / "data/reference/markets_2025.csv"]
OUT = REPO / "analysis/market_rules.csv"

STORM_IDS = {"isaias": "AL092026", "fay": "AL062026", "dolly": "AL042026", "imelda": "AL092025", "melissa": "AL132025"}

# (pattern, decision, direction, reason). decision is "include" or "exclude".
RULES = [
    (r"china|japan|hawaii|pacific|typhoon|south korea|honshu|mexico|saudel|lala|dolphin|karina|lowell|norbert"
     r"|polo|odalys|surigae", "exclude", 0, "not an Atlantic market"),
    (r"\bcsu\b", "exclude", 0, "about a seasonal forecast, not a storm"),
    (r"first (atlantic )?hurricane .*form between|next (pacific )?hurricane form between",
     "exclude", 0, "timing bin: direction depends on when, not whether"),
    (r"name of the first hurricane", "exclude", 0, "name bin: direction depends on which storm"),
    # Bins of a count or a category: lowest bin -1, highest bin +1, middle bins excluded.
    (r"\b0 hurricanes|less than 12 named storms|peak at category 1 or weaker|landfall at category 1 or weaker",
     "include", -1, "lowest bin"),
    (r"7\+ hurricanes|more than 23 named storms|peak at category 5|landfall at category 5",
     "include", 1, "highest bin"),
    (r"1-3 hurricanes|4-6 hurricanes|between \d+ and \d+ named storms|peak at category [234]\b"
     r"|landfall at category [234]\b", "exclude", 0, "middle bin: direction ambiguous"),
    (r"\bno (atlantic )?hurricane|no hurricane", "include", -1, "no-hurricane market"),
    (r"strengthens? to a hurricane|become a category \d|landfall|hits miami|hurricane form by"
     r"|named storm forms", "include", 1, "more storm risk makes YES more likely"),
]


def classify(question):
    q = question.lower()
    scope = next((sid for name, sid in STORM_IDS.items() if re.search(rf"\b{name}\b", q)), "season")
    for pattern, decision, direction, reason in RULES:
        if re.search(pattern, q):
            return {"scope": scope, "include": decision == "include", "direction": direction, "reason": reason}
    return {"scope": scope, "include": False, "direction": 0, "reason": "no rule matched"}


def main():
    rows = {}
    for path in SOURCES:
        with open(path, newline="") as handle:
            for m in csv.DictReader(handle):
                rows[m["condition_id"]] = {"condition_id": m["condition_id"], "question": m["question"],
                                           "start": m["start"], "end": m["end"], **classify(m["question"])}
    OUT.parent.mkdir(exist_ok=True)
    with open(OUT, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["condition_id", "question", "start", "end", "scope", "include",
                                                    "direction", "reason"])
        writer.writeheader()
        writer.writerows(sorted(rows.values(), key=lambda r: (r["start"], r["question"])))
    included = sum(r["include"] for r in rows.values())
    print(f"Wrote {len(rows)} markets ({included} included) to {OUT.relative_to(REPO)}")


if __name__ == "__main__":
    main()
