-- Revenue per top-level category per month, with its share of that month.
-- Built from items, so an order with a phone and a cable counts towards both categories.
with lines as (
    select * from {{ ref('stg_order_lines') }}
),

by_category as (
    select
        date_trunc('month', event_date) as month,
        category_main,
        count(*) as items,
        count(distinct order_id) as orders,
        cast(sum(price) as number(14, 2)) as revenue
    from lines
    group by 1, 2
)

select
    month,
    category_main,
    items,
    orders,
    revenue,
    cast(revenue / nullif(sum(revenue) over (partition by month), 0) as number(6, 4)) as share_of_month,
    rank() over (partition by month order by revenue desc) as rank_in_month
from by_category
