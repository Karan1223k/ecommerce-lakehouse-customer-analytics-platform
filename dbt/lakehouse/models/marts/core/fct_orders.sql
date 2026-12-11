-- One row per order. The data has no order id, so an order = one visit (user + session) with
-- at least one purchase (D14).
with purchases as (
    select * from {{ ref('stg_events') }} where event_type = 'purchase'
),
orders as (
    select
        session_key as order_id,
        user_id,
        user_session,
        min(event_time) as order_time,
        min(event_date) as order_date,  -- UTC date from Silver, never a time-zone-dependent cast
        count(*) as items,
        count(distinct product_id) as distinct_products,
        cast(sum(price) as decimal(14, 2)) as revenue
    from purchases
    group by session_key, user_id, user_session
)
select
    *,
    row_number() over (partition by user_id order by order_time, order_id) as order_number,
    row_number() over (partition by user_id order by order_time, order_id) = 1 as is_first_order
from orders
