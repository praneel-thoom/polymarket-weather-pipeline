"""The README's one chart: the outlook-rise event study, from analysis/results/paths.csv.

    .venv/bin/pip install -r requirements-analysis.txt
    .venv/bin/python scripts/make_readme_chart.py
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

REPO = Path(__file__).resolve().parent.parent
SOURCE = REPO / "analysis" / "results" / "paths.csv"
SUMMARY = REPO / "analysis" / "results" / "summary.csv"
OUT = REPO / "docs" / "img" / "outlook_rise_event_study.png"

BLUE, GREY, INK, INK2, GRID, AXIS = "#257de0", "#666666", "#191919", "#666666", "#e7e7e7", "#c2c2c2"


def main():
    d = pd.read_csv(SOURCE).query("kind == 'outlook_rise'")
    primary = pd.read_csv(SUMMARY).query("analysis == 'PRIMARY outlook_rise' and side == 'pre'").iloc[0]
    plt.rcParams.update({"font.family": "sans-serif", "font.size": 10})
    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=150)
    ax.fill_between(d.hour, d.real_ci_low, d.real_ci_high, color=BLUE, alpha=0.15, lw=0)
    ax.plot(d.hour, d.real, color=BLUE, lw=2)
    ax.plot(d.hour, d.expected_placebo, color=GREY, lw=2, ls=(0, (4, 3)))
    last = d.iloc[-1]
    ax.annotate("Outlook rises", (last.hour, last.real), xytext=(6, 0), textcoords="offset points",
                va="center", color=INK, fontsize=9)
    ax.annotate("Comparable times\n(placebo)", (last.hour, last.expected_placebo), xytext=(6, -2),
                textcoords="offset points", va="center", color=INK2, fontsize=9)
    ax.axvline(0, color=AXIS, lw=1)
    ax.axhline(0, color=AXIS, lw=1)
    ax.text(0.5, 0.97, "NHC raises formation odds", transform=ax.get_xaxis_transform(), color=INK2,
            fontsize=9, va="top")
    ax.set_xlim(-24, 24)
    ax.set_xticks(range(-24, 25, 6))
    ax.grid(axis="y", color=GRID, lw=0.8)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(AXIS)
    ax.tick_params(colors=INK2, length=0)
    ax.set_xlabel("Hours from the NHC outlook", color=INK2)
    ax.set_ylabel("Change in log-odds from the price at the outlook", color=INK2)
    fig.suptitle("Markets did not move more before NHC outlook rises than at comparable times",
                 x=0.07, ha="left", color=INK, fontsize=11.5, fontweight="bold")
    ax.set_title(f"{int(primary.n_events)} outlook rises, {int(primary.n_clusters)} storm clusters, 2025–2026, "
                 "Isaias excluded. Band: 95% CI over storm clusters.", loc="left", color=INK2, fontsize=9)
    fig.text(0.07, 0.01, "Source: analysis/results/paths.csv (src/lead_lag.py)", color=INK2, fontsize=8)
    fig.tight_layout(rect=(0, 0.03, 0.93, 1))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT, facecolor="white")
    print(f"wrote {OUT.relative_to(REPO)}")


if __name__ == "__main__":
    main()
