"""Draws the Databricks vs Snowflake revenue chart from the reconciliation csv.

Run after scripts/snowflake_backfill.py has written reports/snowflake_reconciliation.csv.
"""

import csv
from datetime import date
from pathlib import Path

import matplotlib.dates as mdates
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "reports" / "snowflake_reconciliation.csv"
OUT = ROOT / "docs" / "images" / "snowflake" / "reconciliation_revenue.png"

BLUE, ORANGE = "#257de0", "#f47230"
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"


def main() -> None:
    rows = list(csv.DictReader(SRC.open()))
    rev = {r["day"]: r for r in rows if r["check"] == "order revenue"}
    days = sorted(rev)
    x = [date.fromisoformat(d) for d in days]
    dbx = [float(rev[d]["databricks"]) for d in days]
    sf = [float(rev[d]["snowflake"]) for d in days]
    diff = [round(s - d, 2) for s, d in zip(sf, dbx, strict=True)]
    matched = sum(r["matches"] == "True" for r in rows)

    plt.rcParams.update(
        {
            "font.size": 10,
            "text.color": TEXT,
            "axes.labelcolor": MUTED,
            "xtick.color": MUTED,
            "ytick.color": MUTED,
        }
    )
    fig, (top, bottom) = plt.subplots(
        2, 1, figsize=(10, 5.6), sharex=True, gridspec_kw={"height_ratios": [3, 1]}
    )

    top.plot(x, dbx, color=BLUE, lw=2, label="Databricks (gold.fct_orders)")
    top.plot(
        x,
        sf,
        ls="none",
        marker="o",
        ms=5,
        mfc="white",
        mec=ORANGE,
        mew=1.5,
        label="Snowflake (finance.raw.orders)",
    )
    top.set_ylabel("order revenue per day")
    top.yaxis.set_major_formatter(lambda v, _: f"${v / 1000:,.0f}k")
    top.legend(frameon=False, loc="upper left")
    top.set_title(
        f"Same numbers on both sides: {matched} of {len(rows)} checks match over {len(days)} days",
        loc="left",
        fontsize=12,
        pad=10,
    )

    bottom.axhline(0, color=GRID, lw=1)
    bottom.plot(x, diff, color=ORANGE, lw=2)
    bottom.set_ylim(-1, 1)
    bottom.set_ylabel("Snowflake minus\nDatabricks ($)")
    bottom.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=mdates.TU))
    bottom.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))

    for ax in (top, bottom):
        ax.grid(axis="y", color=GRID, lw=0.8)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.spines["left"].set_color(GRID)
        ax.spines["bottom"].set_color(GRID)

    fig.text(
        0.01,
        0.01,
        "Nov 15 has no orders in the sample, so both sides are 0 that day.",
        color=MUTED,
        fontsize=8.5,
    )
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT, dpi=160)
    print(f"wrote {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
