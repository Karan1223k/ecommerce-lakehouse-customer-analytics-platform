-- A few queries to look at the finance copy in Snowsight.
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE finance_wh;

-- 1. The reconciliation: every check for every day, Databricks vs Snowflake.
SELECT count(DISTINCT day) AS days,
       count(*) AS checks,
       count_if(matches) AS matched,
       count_if(NOT matches) AS mismatched
FROM finance.audit.reconciliation;

-- 2. Revenue per day, split into new and returning customers.
SELECT order_date, orders, buyers, revenue, new_customer_revenue,
       returning_customer_revenue, avg_order_value
FROM finance.marts.fin_daily_revenue
ORDER BY order_date;

-- 3. Top categories per month.
SELECT month, category_main, revenue, share_of_month, rank_in_month
FROM finance.marts.fin_revenue_by_category_month
WHERE rank_in_month <= 5
ORDER BY month, rank_in_month;

-- 4. Warehouse settings and the spending cap.
SHOW WAREHOUSES LIKE 'FINANCE_WH';
SHOW RESOURCE MONITORS;
