-- One row per user. Caveat: the data starts on 2019-10-01, so "first seen" and "first order"
-- mean first within the data (cohorts are left-censored).
with activity as (
    select
        user_id,
        min(event_time) as first_seen_at,
        max(event_time) as last_seen_at,
        count(distinct session_key) as sessions,
        count(*) as events
    from {{ ref('stg_events') }}
    group by user_id
),
buying as (
    select
        user_id,
        min(order_time) as first_order_at,
        max(order_time) as last_order_at,
        count(*) as orders,
        cast(sum(revenue) as decimal(14, 2)) as lifetime_revenue
    from {{ ref('fct_orders') }}
    group by user_id
)
select
    a.user_id,
    a.first_seen_at,
    a.last_seen_at,
    cast(a.first_seen_at as date) as first_seen_date,
    a.sessions,
    a.events,
    b.first_order_at,
    b.last_order_at,
    cast({{ dbt.date_trunc('week', 'b.first_order_at') }} as date) as first_order_week,
    coalesce(b.orders, 0) as orders,
    coalesce(b.lifetime_revenue, 0) as lifetime_revenue,
    b.user_id is not null as is_buyer
from activity a
left join buying b on b.user_id = a.user_id
