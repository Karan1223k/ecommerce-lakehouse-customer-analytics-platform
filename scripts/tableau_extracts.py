"""Small CSVs for the Tableau dashboard, one per page (plus a couple of helpers).

Tableau Public can't connect to Databricks and the workbook is public anyway, so it only gets
totals, never user ids. Needs `make export-bi` and the segmentation notebook (04) first.

Usage: uv run python scripts/tableau_extracts.py
"""

from pathlib import Path

import duckdb

EXPORTS = Path("bi/exports")
OUT = Path("bi/tableau")
MIN_BRAND_VISITS = 100_000  # same cut as notebook 01, so a tiny brand can't top the list

BREAKDOWN = f"""
    WITH f AS (
        SELECT 'Overall' AS level, 'All visits' AS item, * EXCLUDE scope FROM funnel_overall
        UNION ALL
        SELECT 'Category', CASE category_main WHEN 'country_yard' THEN 'Country & yard'
                   ELSE upper(category_main[1]) || category_main[2:] END,
               * EXCLUDE category_main FROM funnel_by_category
        UNION ALL
        SELECT 'Brand', CASE WHEN len(brand) <= 2 THEN upper(brand)
                   ELSE upper(brand[1]) || brand[2:] END,
               * EXCLUDE brand FROM funnel_by_brand
        WHERE sessions_viewed >= {MIN_BRAND_VISITS} AND brand <> 'unknown'
        UNION ALL
        SELECT 'Price', price_band[4:], * EXCLUDE price_band FROM funnel_by_price_band
    )
    SELECT level, item,
           CASE WHEN level = 'Price' THEN list_position(
               ['under $10', '$10-50', '$50-100', '$100-250', '$250-500', '$500-1000', '$1000+'],
               item) END AS price_order,
           sessions_viewed AS visits_viewed, sessions_carted AS visits_carted,
           sessions_purchased AS visits_bought, sessions_cart_abandoned AS visits_cart_abandoned
    FROM f ORDER BY level, price_order, visits_viewed DESC
"""
PROFILE = """
    WITH u AS (
        UNPIVOT (SELECT segment, recency_days::DOUBLE AS "Days since last order",
                        frequency::DOUBLE AS "Orders", monetary AS "Total spend",
                        views_per_session AS "Views per visit",
                        active_days::DOUBLE AS "Active days",
                        categories::DOUBLE AS "Categories viewed",
                        avg_viewed_price AS "Price of items viewed"
                 FROM customer_segments)
        ON COLUMNS(* EXCLUDE segment) INTO NAME trait VALUE v
    ), overall AS (SELECT trait, avg(v) AS all_buyers FROM u GROUP BY 1)
    SELECT segment, trait, round(avg(v), 2) AS segment_average,
           round(any_value(all_buyers), 2) AS all_buyers_average,
           round(avg(v) / any_value(all_buyers), 3) AS times_average
    FROM u JOIN overall USING (trait) GROUP BY 1, 2 ORDER BY 2, 1
"""
EXTRACTS = {
    "1_daily": """
        SELECT date_day AS date, day_name, sessions AS visits, active_users, orders, buyers,
               first_orders, revenue, event_name, kpis_reliable,
               CASE WHEN date_day = DATE '2019-11-15' THEN 'Purchases not recorded' END AS note
        FROM mart_daily_kpis ORDER BY 1""",
    "2_funnel_steps": f"""
        WITH b AS ({BREAKDOWN})
        SELECT 1 AS step_order, 'Viewed a product' AS step, visits_viewed AS visits,
               1.0 AS share_of_viewed FROM b WHERE level = 'Overall'
        UNION ALL SELECT 2, 'Added to cart', visits_carted, visits_carted / visits_viewed
        FROM b WHERE level = 'Overall'
        UNION ALL SELECT 3, 'Bought', visits_bought, visits_bought / visits_viewed
        FROM b WHERE level = 'Overall' ORDER BY 1""",
    "2_funnel_breakdown": BREAKDOWN,
    "3_cohorts": """
        SELECT cohort_week, week_number, cohort_customers, active_customers, retention_rate
        FROM mart_cohort_retention ORDER BY 1, 2""",
    "4_segments": """
        SELECT segment, rfm_segment, count(*) AS buyers, sum(frequency)::BIGINT AS orders,
               round(sum(monetary), 2) AS revenue
        FROM customer_segments GROUP BY 1, 2 ORDER BY 1, 3 DESC""",
    "4_segment_profile": PROFILE,
}


def main() -> int:
    con = duckdb.connect()
    for f in sorted(EXPORTS.glob("*.parquet")):
        con.execute(f"CREATE VIEW {f.stem} AS SELECT * FROM read_parquet('{f}')")
    for name, sql in EXTRACTS.items():
        df = con.execute(sql).df()
        df.to_csv(OUT / f"{name}.csv", index=False)
        print(f"{name + '.csv':<26}{len(df):>5} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
