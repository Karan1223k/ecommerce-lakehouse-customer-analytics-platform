"""Build the Excel workbook for the marketing side: segment summary + campaign what-if.

Everything on the sheets is a live formula over the Data and Return rates sheets, so changing an
input updates the answer. XlsxWriter can't calculate, so I build the file twice: once to let the
`formulas` library work out every cell, then again with those results saved in, so previews and
phones show numbers too.

Usage: uv run python scripts/segment_workbook.py
"""

import tempfile
from pathlib import Path

import duckdb
import formulas
import xlsxwriter

EXPORTS = Path("bi/exports")
OUT = Path("bi/excel/customer_segments.xlsx")
BLUE, TEXT, MUTED, GRID = "#257DE0", "#191919", "#666666", "#D9D9D9"
SEGMENTS = {  # name -> (who they are, what to do with them)
    "Loyal regulars": ("About 6 orders each, active on many days, bought recently",
                       "Keep them happy: early access and good service, not discounts"),
    "Big-ticket buyers": ("Usually one order, pricey items, decide fast",
                          "Follow up after the first order with things that go with it"),
    "Researchers": ("Browse a lot over many days, then buy one mid-priced thing",
                    "Help them decide: comparisons, reviews, back-in-stock notes"),
    "Bargain one-timers": ("One cheap order, in and out",
                           "Keep it cheap: automated messages only"),
}
RFM = ["Champions", "Loyal", "Promising big spenders", "New customers", "Needs attention",
       "At risk", "Lost big spenders", "Hibernating"]
BANDS = ["under $50", "$50-100", "$100-250", "$250-500", "$500-1000", "$1000+"]
ALL_SIZES = "All order sizes"
LATE, EVERYONE = "Not back after 7 days", "All first-time buyers"

DATA_SQL = """
    SELECT segment, rfm_segment,
           CASE WHEN frequency = 1 THEN '1 order' WHEN frequency = 2 THEN '2 orders'
                WHEN frequency <= 5 THEN '3-5 orders' ELSE '6+ orders' END AS orders_band,
           CASE WHEN recency_days <= 7 THEN '01-07 days' WHEN recency_days <= 14 THEN '08-14 days'
                WHEN recency_days <= 30 THEN '15-30 days' ELSE '31+ days' END AS last_order,
           count(*) AS buyers, sum(frequency)::BIGINT AS orders, round(sum(monetary), 2) AS revenue
    FROM customer_segments GROUP BY ALL ORDER BY ALL
"""
# First-time buyers from Oct 8-31 get a full 30 days to come back before the data ends. The first
# week of October is skipped because many of those "new" buyers were already customers. Coming
# back means an order on a later day: same-day orders are mostly one shopping trip in two visits.
RATES_SQL = """
    WITH o AS (SELECT user_id, order_date AS d, order_number AS n, revenue::DOUBLE AS r
               FROM fct_orders),
    days AS (SELECT user_id, d, arg_min(r, n) AS r FROM o GROUP BY ALL),
    firsts AS (SELECT user_id, d, r FROM o
               WHERE n = 1 AND d BETWEEN '2019-10-08' AND '2019-10-31'),
    nxt AS (SELECT f.user_id, f.r, min(x.d) - f.d AS gap, arg_min(x.r, x.d) AS next_r
            FROM firsts f LEFT JOIN days x ON x.user_id = f.user_id AND x.d > f.d
            GROUP BY f.user_id, f.r, f.d)
    SELECT CASE WHEN r < 50 THEN 1 WHEN r < 100 THEN 2 WHEN r < 250 THEN 3 WHEN r < 500 THEN 4
                WHEN r < 1000 THEN 5 ELSE 6 END AS band,
           count(*) AS buyers,
           count(*) FILTER (gap <= 30) AS back,
           sum(next_r) FILTER (gap <= 30) AS back_revenue,
           count(*) FILTER (gap IS NULL OR gap > 7) AS waiting,
           count(*) FILTER (gap BETWEEN 8 AND 30) AS late_back,
           sum(next_r) FILTER (gap BETWEEN 8 AND 30) AS late_revenue
    FROM nxt GROUP BY 1 ORDER BY 1
"""


def load():
    con = duckdb.connect()
    for t in ("customer_segments", "fct_orders"):
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{EXPORTS / t}.parquet')")
    return con.execute(DATA_SQL).fetchall(), con.execute(RATES_SQL).fetchall()


def build(path: Path, data, rates, values: dict) -> None:
    wb = xlsxwriter.Workbook(path, {"use_future_functions": True})
    wb.set_calc_mode("auto")
    base = {"font_name": "Arial", "font_size": 10, "font_color": TEXT, "valign": "vcenter"}
    wb.formats[0].set_font_name("Arial")
    wb.formats[0].set_font_size(10)
    cache: dict = {}

    def fmt(**kw):
        key = tuple(sorted(kw.items()))
        if key not in cache:
            cache[key] = wb.add_format(base | kw)
        return cache[key]

    title, sub = fmt(bold=True, font_size=16), fmt(font_color=MUTED)
    h2 = fmt(bold=True, font_size=12)
    head = fmt(bold=True, font_color="#FFFFFF", bg_color=BLUE, text_wrap=True)
    head_r = fmt(bold=True, font_color="#FFFFFF", bg_color=BLUE, text_wrap=True, align="right")
    wrap = fmt(text_wrap=True, valign="top")
    num, usd, usd2, pct, dec = "#,##0;(#,##0);-", "$#,##0;($#,##0);-", "$#,##0.00", "0.0%", "0.0"
    entry = {"font_color": "#0000FF", "bg_color": "#FFFF00", "border": 1, "border_color": GRID}
    total = {"bold": True, "top": 1}

    names = ["Start here", "Segments", "Segment by RFM", "What-if", "Return rates", "Data"]
    ws = {n: wb.add_worksheet(n) for n in names}
    for s in ws.values():
        s.hide_gridlines(2)
    tabs = ((names[1], BLUE), (names[2], BLUE), (names[3], "#F2A600"))
    for n, colour in tabs:
        ws[n].set_tab_color(colour)

    def f(sheet: str, cell: str, formula: str, **kw):
        ws[sheet].write_formula(cell, formula, fmt(**kw), values.get((sheet.upper(), cell), 0))

    # --- Data
    s, last = ws["Data"], len(data) + 1
    cols = ["segment", "rfm_segment", "orders_band", "last_order", "buyers", "orders", "revenue"]
    s.add_table(0, 0, last - 1, 6, {
        "name": "SegmentData", "data": [list(r) for r in data], "style": "Table Style Light 1",
        "columns": [{"header": c, "format": fmt(num_format=usd2 if c == "revenue" else "#,##0")
                     if c in cols[4:] else fmt()} for c in cols]})
    s.set_column("A:B", 24)
    s.set_column("C:F", 14)
    s.set_column("G:G", 18)
    s.freeze_panes(1, 0)
    rng = {c: f"Data!${x}$2:${x}${last}" for c, x in zip(cols, "ABCDEFG", strict=True)}

    # --- Segments
    n, s = "Segments", ws["Segments"]
    s.write("A1", "Customer segments", title)
    s.write("A2", "697,470 people who bought at least once, Oct to Nov 2019", sub)
    for c, t in enumerate(["Segment", "Buyers", "Share of buyers", "Orders", "Revenue",
                           "Share of revenue", "Orders per buyer", "Average order",
                           "Revenue per buyer", "Bought only once"]):
        s.write(3, c, t, head_r if c else head)
    s.set_row(3, 30)
    for r, seg in enumerate(SEGMENTS, start=5):
        s.write(f"A{r}", seg, fmt())
        for col, field, nf in (("B", "buyers", num), ("D", "orders", num), ("E", "revenue", usd)):
            f(n, f"{col}{r}", f"=SUMIFS({rng[field]},{rng['segment']},$A{r})", num_format=nf)
        f(n, f"J{r}", f"=SUMIFS({rng['buyers']},{rng['segment']},$A{r},"
                      f"{rng['orders_band']},\"1 order\")/B{r}", num_format=pct)
    s.write("A9", "All buyers", fmt(**total))
    for col, nf in (("B", num), ("D", num), ("E", usd)):
        f(n, f"{col}9", f"=SUM({col}5:{col}8)", num_format=nf, **total)
    f(n, "J9", f"=SUMIFS({rng['buyers']},{rng['orders_band']},\"1 order\")/B9", num_format=pct,
      **total)
    for r in range(5, 10):
        k = total if r == 9 else {}
        f(n, f"C{r}", f"=B{r}/B$9", num_format=pct, **k)
        f(n, f"F{r}", f"=E{r}/E$9", num_format=pct, **k)
        f(n, f"G{r}", f"=D{r}/B{r}", num_format=dec, **k)
        f(n, f"H{r}", f"=E{r}/D{r}", num_format=usd, **k)
        f(n, f"I{r}", f"=E{r}/B{r}", num_format=usd, **k)
    s.write("A12", "Look up one segment", h2)
    s.write("A13", "Pick a segment", fmt())
    s.merge_range("B13:C13", "Big-ticket buyers", fmt(**entry))
    s.data_validation("B13", {"validate": "list", "source": "=$A$5:$A$8"})
    for r, (label, col, nf) in enumerate((("Buyers", "B", num), ("Share of revenue", "F", pct),
                                          ("Average order", "H", usd),
                                          ("Revenue per buyer", "I", usd)), start=14):
        s.write(f"A{r}", label, fmt())
        f(n, f"B{r}", f"=XLOOKUP($B$13,$A$5:$A$8,${col}$5:${col}$8)", num_format=nf)
    for r, label, col in ((18, "Who they are", "B"), (19, "What to do", "F")):
        s.write(f"A{r}", label, fmt())
        f(n, f"B{r}", f"=XLOOKUP($B$13,$A$23:$A$26,${col}$23:${col}$26)")
    s.write("A22", "Segment", head)
    s.merge_range("B22:E22", "Who they are", head)
    s.merge_range("F22:J22", "What to do", head)
    for r, (seg, (who, todo)) in enumerate(SEGMENTS.items(), start=23):
        s.write(f"A{r}", seg, fmt())
        s.merge_range(f"B{r}:E{r}", who, fmt())
        s.merge_range(f"F{r}:J{r}", todo, fmt())
    s.set_column("A:A", 24)
    s.set_column("B:J", 14)
    chart = wb.add_chart({"type": "bar"})
    for col, name, colour in (("C", "Share of buyers", "#C2C2C2"),
                              ("F", "Share of revenue", BLUE)):
        chart.add_series({"name": name, "categories": "=Segments!$A$5:$A$8",
                          "values": f"=Segments!${col}$5:${col}$8", "fill": {"color": colour},
                          "gap": 60, "data_labels": {"value": True, "num_format": "0%"}})
    chart.set_title({"name": "14% of buyers bring in 53% of revenue",
                     "name_font": {"name": "Arial", "size": 12}, "overlay": False})
    chart.set_y_axis({"reverse": True, "line": {"none": True}})
    chart.set_x_axis({"visible": False, "major_gridlines": {"visible": False}})
    chart.set_legend({"position": "bottom"})
    chart.set_size({"width": 760, "height": 300})
    s.insert_chart("A29", chart)

    # --- Segment by RFM
    n, s = "Segment by RFM", ws["Segment by RFM"]
    s.write("A1", "Segments against RFM groups", title)
    s.write("A2", "Pick what to show in the yellow cell. RFM groups come from fixed rules, "
                  "segments come from clustering.", sub)
    s.write("A4", "Show", fmt())
    s.write("B4", "revenue", fmt(**entry))
    s.data_validation("B4", {"validate": "list", "source": ["buyers", "orders", "revenue"]})
    s.write("A6", "RFM group", head)
    for c, seg in zip("BCDE", SEGMENTS, strict=True):
        s.write(f"{c}6", seg, head_r)
    s.write("F6", "Total", head_r)
    s.write("G6", "Share", head_r)
    for r, g in enumerate(RFM, start=7):
        s.write(f"A{r}", g, fmt())
        for c in "BCDE":
            where = f"{rng['segment']},{c}$6,{rng['rfm_segment']},$A{r}"
            sums = [f'IF($B$4="{m}",SUMIFS({rng[m]},{where}),0)' for m in cols[4:]]
            f(n, f"{c}{r}", "=" + "+".join(sums), num_format=num)
        f(n, f"F{r}", f"=SUM(B{r}:E{r})", num_format=num, bold=True)
        f(n, f"G{r}", f"=F{r}/F$15", num_format=pct)
    s.write("A15", "Total", fmt(**total))
    for c in "BCDEF":
        f(n, f"{c}15", f"=SUM({c}7:{c}14)", num_format=num, **total)
    f(n, "G15", "=F15/F$15", num_format=pct, **total)
    s.conditional_format("B7:E14", {"type": "2_color_scale", "min_color": "#FFFFFF",
                                    "max_color": "#8FBDF0"})
    s.set_column("A:A", 26)
    s.set_column("B:G", 18)

    # --- Return rates (measured)
    n, s = "Return rates", ws["Return rates"]
    s.write("A1", "How often first-time buyers come back", title)
    s.write("A2", "Measured, not assumed. First orders from Oct 8 to 31, each followed for 30 "
                  "days. Only orders on a later day count.", sub)
    for c, t in enumerate(["First order size", "First-time buyers", "Came back in days 1-30",
                           "Value of those orders", "Not back after 7 days",
                           "Of those, back in days 8-30", "Value of those orders ",
                           "Buyers per week", "Return rate, days 1-30", "Average return order",
                           "Not back after 7 days, per week", "Return rate, days 8-30",
                           "Average return order "]):
        s.write(3, c, t, head_r if c else head)
    s.set_row(3, 45)
    s.write("A5", ALL_SIZES, fmt(bold=True))
    for c in "BCDEFG":
        f(n, f"{c}5", f"=SUM({c}6:{c}11)", num_format=usd if c in "DG" else num, bold=True)
    for r, row in enumerate(rates, start=6):
        s.write(f"A{r}", BANDS[row[0] - 1], fmt())
        for c, v in zip("BCDEFG", row[1:], strict=True):
            s.write_number(f"{c}{r}", round(v, 2), fmt(num_format=usd if c in "DG" else num))
    for r in range(5, 12):
        k = {"bold": True} if r == 5 else {}
        f(n, f"H{r}", f"=B{r}/24*7", num_format=num, **k)
        f(n, f"I{r}", f"=C{r}/B{r}", num_format=pct, **k)
        f(n, f"J{r}", f"=D{r}/C{r}", num_format=usd, **k)
        f(n, f"K{r}", f"=E{r}/24*7", num_format=num, **k)
        f(n, f"L{r}", f"=F{r}/E{r}", num_format=pct, **k)
        f(n, f"M{r}", f"=G{r}/F{r}", num_format=usd, **k)
    s.write("A13", "Oct 8 to 31 is 24 days, so per week = count / 24 * 7.", sub)
    s.write("A14", "Some of these 30-day windows include the Nov 14 to 17 sale, so a quiet month "
                   "would be a bit lower.", sub)
    s.set_column("A:A", 20)
    s.set_column("B:M", 15)
    s.freeze_panes(4, 1)

    # --- What-if
    n, s = "What-if", ws["What-if"]
    s.write("A1", "What if we follow up with first-time buyers?", title)
    s.write("A2", "Change the yellow cells. Everything else updates.", sub)
    s.write("A4", "The campaign", h2)
    for r, label, v, nf, note in (
        (5, "First order size", ALL_SIZES, "General", "Pick from the list"),
        (6, "Who gets a message", LATE, "General", "Pick from the list"),
        (7, "Weeks it runs", 4, "0", "My choice"),
        (8, "Share we can reach", 0.6, "0%", "Assumption: people who allow messages"),
        (9, "Profit margin before discount", 0.2, "0%", "Assumption: costs aren't in the data"),
        (10, "Cost per message", 0.05, "$0.00", "Assumption"),
        (11, "Returning buyers who'd use a coupon anyway", 1, "0%",
         "Assumption: 100% is the cautious case"),
        (12, "One-off setup cost", 5000, "$#,##0", "Assumption"),
    ):
        s.write(f"A{r}", label, fmt())
        s.write(f"B{r}", v, fmt(num_format=nf, align="right", **entry))
        s.write(f"C{r}", note, sub)
    s.data_validation("B5", {"validate": "list", "source": "='Return rates'!$A$5:$A$11"})
    s.data_validation("B6", {"validate": "list", "source": [LATE, EVERYONE]})
    s.data_validation("B8:B9", {"validate": "decimal", "criteria": "between", "minimum": 0,
                                "maximum": 1})
    s.data_validation("B11", {"validate": "decimal", "criteria": "between", "minimum": 0,
                              "maximum": 1})
    s.write("A14", "From the data", h2)
    for r, label, late, full, nf in ((15, "People per week", "K", "H", num),
                                     (16, "Come back without any message", "L", "I", pct),
                                     (17, "Average order when they do", "M", "J", usd)):
        s.write(f"A{r}", label, fmt())
        look = "XLOOKUP($B$5,'Return rates'!$A$5:$A$11,'Return rates'!${0}$5:${0}$11)"
        f(n, f"B{r}", f'=IF($B$6="{LATE}",{look.format(late)},{look.format(full)})',
          num_format=nf, font_color="#008000")
    s.write("A19", "Three offers", h2)
    s.write("A20", "", head)
    offers = (("B", "Reminder only", 0, 0.01), ("C", "5% coupon", 0.05, 0.02),
              ("D", "10% coupon", 0.10, 0.03))
    s.write("A21", "Discount", fmt())
    s.write("A22", "Extra people who come back (1% = 1 in 100)", fmt())
    s.write("E22", "Assumption: only a test can tell", sub)
    rows = (
        (24, "People messaged", "=$B$15*$B$7*$B$8", num),
        (25, "Would have come back anyway", "={c}24*$B$16", num),
        (26, "Extra orders", "={c}24*{c}22", num),
        (27, "Extra revenue, before discount", "={c}26*$B$17", usd),
        (29, "Profit on the extra orders", "={c}27*$B$9", usd),
        (30, "Coupons on the extra orders", "=-{c}27*{c}21", usd),
        (31, "Coupons for people coming back anyway", "=-{c}25*$B$17*{c}21*$B$11", usd),
        (32, "Messages", "=-{c}24*$B$10", usd),
        (33, "Setup", "=-$B$12", usd),
    )
    for c, name, disc, lift in offers:
        s.write(f"{c}20", name, head_r)
        s.write(f"{c}21", disc, fmt(num_format="0%", **entry))
        s.write(f"{c}22", lift, fmt(num_format=pct, **entry))
        for r, label, formula, nf in rows:
            s.write(f"A{r}", label, fmt())
            f(n, f"{c}{r}", formula.format(c=c), num_format=nf)
        f(n, f"{c}34", f"=SUM({c}29:{c}33)", num_format=usd, **total)
        f(n, f"{c}35", f'=IF(OR($B$9<={c}21,{c}24=0),"never",($B$16*$B$17*{c}21*$B$11+$B$10'
                       f'+$B$12/{c}24)/($B$17*($B$9-{c}21)))', num_format="0.00%", align="right")
        f(n, f"{c}36", f'=IF({c}34>0,"Makes money","Loses money")', align="right")
    s.write("A34", "Net profit", fmt(**total))
    s.write("A35", "Extra people needed to break even", fmt())
    s.write("A36", "Verdict", fmt())
    good = wb.add_format({"font_color": "#006100", "bg_color": "#E2F3E5"})
    bad = wb.add_format({"font_color": "#9C0006", "bg_color": "#FBE3E4"})
    for area in ("B34:D34", "B42:F47"):
        s.conditional_format(area, {"type": "cell", "criteria": ">", "value": 0, "format": good})
        s.conditional_format(area, {"type": "cell", "criteria": "<", "value": 0, "format": bad})
    s.write("A39", "Net profit for any mix of discount and effect", h2)
    s.write("A40", "Down: extra people who come back. Across: discount. Same campaign as above.",
            sub)
    s.write("A41", "Extra people who come back", head)
    for c, d in zip("BCDEF", (0, 0.025, 0.05, 0.075, 0.10), strict=True):
        s.write(f"{c}41", d, fmt(bold=True, font_color="#FFFFFF", bg_color=BLUE,
                                 num_format="0.0%"))
    for r, lift in enumerate((0.0025, 0.005, 0.01, 0.02, 0.03, 0.05), start=42):
        s.write(f"A{r}", lift, fmt(num_format="0.00%", align="left"))
        for c in "BCDEF":
            f(n, f"{c}{r}", f"=$B$24*($A{r}*$B$17*($B$9-{c}$41)-$B$16*$B$17*{c}$41*$B$11-$B$10)"
                            f"-$B$12", num_format=usd)
    s.set_column("A:A", 44)
    s.set_column("B:B", 24)
    s.set_column("C:F", 17)
    s.freeze_panes(3, 0)

    # --- Start here
    s = ws["Start here"]
    s.set_column("A:A", 22)
    s.set_column("B:B", 92)
    s.write("A1", "Customer segments and campaign what-if", title)
    s.write("A2", "REES46 online store data, Oct 1 to Nov 30 2019. Amounts in dollars.", sub)
    s.write("A4", "Sheet", head)
    s.write("B4", "What it's for", head)
    lines = (
        ("Segments", "The 4 customer groups, what they're worth, and a lookup for one group."),
        ("Segment by RFM", "The same people split by RFM group. Choose buyers, orders or revenue."),
        ("What-if", "Does a follow-up campaign pay off? Change the yellow cells and see."),
        ("Return rates", "How often first-time buyers really come back. Feeds the what-if."),
        ("Data", "The totals behind the segment sheets. No individual customers in here."),
    )
    for r, (a, b) in enumerate(lines, start=5):
        s.write_url(f"A{r}", f"internal:'{a}'!A1", fmt(font_color=BLUE, underline=1), a)
        s.write(f"B{r}", b, wrap)
    s.write("A11", "Colours", h2)
    s.write("A12", "Yellow, blue text", fmt(**entry))
    s.write("B12", "Yours to change. Example: set 'Share we can reach' to 40%.", wrap)
    s.write("A13", "Black text", fmt())
    s.write("B13", "Formulas. Leave these alone.", wrap)
    s.write("A14", "Green text", fmt(font_color="#008000"))
    s.write("B14", "Pulled in from another sheet.", wrap)
    s.write("A16", "Good to know", h2)
    notes = (
        ("Margin is a guess", "The data has prices but no costs. 20% is a placeholder, put the "
                              "real one in before deciding anything."),
        ("Effect is a guess", "Nobody has run this campaign. The extra people who come back is "
                              "what a test would measure."),
        ("Segments look back", "They're built from the full two months, including how often people "
                               "bought. So they describe customers, they don't predict them. The "
                               "what-if uses first order size instead, which is known on day one."),
        ("Nov 15", "The store's tracker logged no purchases that day, so November totals are a "
                   "bit low."),
    )
    for r, (a, b) in enumerate(notes, start=17):
        s.write(f"A{r}", a, fmt(valign="top"))
        s.write(f"B{r}", b, wrap)
        s.set_row(r - 1, 15 * (1 + len(b) // 125))
    for x in ws.values():
        x.set_landscape()
        x.fit_to_pages(1, 0)
    ws["Start here"].activate()
    wb.close()


def calculate(path: Path) -> dict:
    """Work out every cell with the formulas library -> {(SHEET, cell): value}."""
    solution = formulas.ExcelModel().loads(str(path)).finish().calculate()
    out = {}
    for key, cell in solution.items():
        if ":" in str(key) or "!" not in str(key) or not hasattr(cell, "value"):
            continue
        sheet, ref = str(key).rsplit("!", 1)
        v = cell.value[0, 0]
        v = v.item() if hasattr(v, "item") else v
        out[sheet.split("]")[1].strip("'").upper(), ref] = 0 if v == 0 else v  # no "-0"
    return out


def main() -> int:
    data, rates = load()
    with tempfile.TemporaryDirectory() as tmp:
        draft = Path(tmp) / "draft.xlsx"
        build(draft, data, rates, {})
        values = calculate(draft)
    broken = {k: v for k, v in values.items() if str(v).startswith("#")}
    if broken:
        raise ValueError(f"formulas with errors: {broken}")
    build(OUT, data, rates, values)
    print(f"{OUT}: {len(data)} data rows, {OUT.stat().st_size / 1e3:.0f} KB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
