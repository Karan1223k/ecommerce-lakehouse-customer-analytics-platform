"""Shared setup for the analysis notebooks: paths, DuckDB over the exports, chart style.

Run `make export-bi` first. Every Parquet file in bi/exports/ shows up as a view with the
same name, so the notebooks can just write SQL like `SELECT * FROM fct_orders`.
"""

from pathlib import Path

import duckdb
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve()
while not (ROOT / "pyproject.toml").exists():
    ROOT = ROOT.parent
EXPORTS = ROOT / "bi" / "exports"
FIG = ROOT / "analysis" / "figures"
FIG.mkdir(parents=True, exist_ok=True)

# Colours: one blue for a single series, grey for context, and a fixed order for categories
# (checked for colour blindness; the lighter ones always get a direct label).
BLUE, ORANGE, GREY = "#257de0", "#f47230", "#c2c2c2"
CATEGORICAL = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
TEXT, MUTED, GRID = "#191919", "#666666", "#e7e7e7"

plt.rcParams.update({
    "figure.dpi": 110, "savefig.dpi": 150, "savefig.bbox": "tight",
    "axes.edgecolor": GRID, "axes.labelcolor": MUTED, "axes.titlecolor": TEXT,
    "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "axes.grid": True, "axes.axisbelow": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False,
    "xtick.color": MUTED, "ytick.color": MUTED, "font.size": 9, "legend.frameon": False,
    "lines.linewidth": 2,
})


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")  # the pipeline is all UTC, don't let the laptop shift it
    files = sorted(EXPORTS.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No exports in {EXPORTS}. Run `make export-bi` first.")
    for f in files:
        con.execute(f"CREATE VIEW {f.stem} AS SELECT * FROM read_parquet('{f}')")
    return con


def date_axis(ax) -> None:
    ax.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=mdates.FR, interval=2))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))


def save(fig, name: str) -> None:
    fig.savefig(FIG / f"{name}.png")
