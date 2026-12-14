-- One row per day: what finance looks at first. New vs returning split comes from
-- whether it was the customer's first order.
with orders as (
    select * from {{ ref('stg_orders') }}
)

select
    order_date,
    count(*) as orders,
    count(distinct user_id) as buyers,
    sum(items) as items,
    cast(sum(revenue) as number(14, 2)) as revenue,
    cast(sum(case when is_first_order then revenue else 0 end) as number(14, 2)) as new_customer_revenue,
    cast(sum(case when not is_first_order then revenue else 0 end) as number(14, 2)) as returning_customer_revenue,
    cast(sum(revenue) / nullif(count(*), 0) as number(12, 2)) as avg_order_value
from orders
group by order_date
