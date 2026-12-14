-- Average order value per day, smoothed over 7 days, and compared with the same weekday
-- a week earlier (weekday matters for an online shop).
with daily as (
    select order_date, orders, revenue, avg_order_value
    from {{ ref('fin_daily_revenue') }}
)

select
    order_date,
    orders,
    revenue,
    avg_order_value,
    cast(
        sum(revenue) over (order by order_date rows between 6 preceding and current row)
        / nullif(sum(orders) over (order by order_date rows between 6 preceding and current row), 0)
        as number(12, 2)
    ) as avg_order_value_7d,
    lag(avg_order_value, 7) over (order by order_date) as avg_order_value_week_before,
    cast(
        avg_order_value / nullif(lag(avg_order_value, 7) over (order by order_date), 0) - 1
        as number(8, 4)
    ) as aov_change_vs_week_before
from daily
