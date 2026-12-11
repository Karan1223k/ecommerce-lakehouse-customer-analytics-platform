-- One row per day: traffic, funnel counts, orders, revenue and conversion.
-- kpis_reliable = false on days with a known tracking problem (Nov 15).
with events as (
    select
        event_date,
        count(distinct user_id) as active_users,
        count(distinct session_key) as sessions,
        sum(case when event_type = 'view' then 1 else 0 end) as views,
        sum(case when event_type = 'cart' then 1 else 0 end) as carts,
        sum(case when event_type = 'purchase' then 1 else 0 end) as purchased_items
    from {{ ref('fct_events') }}
    group by event_date
),
orders as (
    select
        order_date,
        count(*) as orders,
        count(distinct user_id) as buyers,
        sum(case when is_first_order then 1 else 0 end) as first_orders,
        sum(revenue) as revenue
    from {{ ref('fct_orders') }}
    group by order_date
)
select
    d.date_day,
    d.day_name,
    d.is_weekend,
    d.is_known_event,
    d.event_name,
    d.kpis_reliable,
    coalesce(e.active_users, 0) as active_users,
    coalesce(e.sessions, 0) as sessions,
    coalesce(e.views, 0) as views,
    coalesce(e.carts, 0) as carts,
    coalesce(e.purchased_items, 0) as purchased_items,
    coalesce(o.orders, 0) as orders,
    coalesce(o.buyers, 0) as buyers,
    coalesce(o.first_orders, 0) as first_orders,
    cast(coalesce(o.revenue, 0) as decimal(14, 2)) as revenue,
    {{ safe_divide('o.revenue', 'o.orders') }} as avg_order_value,
    {{ safe_divide('o.orders', 'e.sessions') }} as session_conversion_rate,
    {{ safe_divide('e.carts', 'e.views') }} as cart_per_view
from {{ ref('dim_date') }} d
left join events e on e.event_date = d.date_day
left join orders o on o.order_date = d.date_day
