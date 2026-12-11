-- Session funnel per day and top-level category: how many visits viewed, carted and bought.
-- category_main = 'ALL' rows count each visit once across all categories (distinct visits
-- don't add up across categories).
with session_category as (
    select
        event_date,
        session_key,
        category_main,
        max(case when event_type = 'view' then 1 else 0 end) as viewed,
        max(case when event_type = 'cart' then 1 else 0 end) as carted,
        max(case when event_type = 'purchase' then 1 else 0 end) as purchased
    from {{ ref('fct_events') }}
    group by event_date, session_key, category_main
),
session_all as (
    select
        event_date,
        session_key,
        'ALL' as category_main,
        max(viewed) as viewed,
        max(carted) as carted,
        max(purchased) as purchased
    from session_category
    group by event_date, session_key
),
combined as (
    select * from session_category
    union all
    select * from session_all
)
select
    event_date,
    category_main,
    count(*) as sessions,
    sum(viewed) as sessions_viewed,
    sum(carted) as sessions_carted,
    sum(purchased) as sessions_purchased,
    {{ safe_divide('sum(carted)', 'sum(viewed)') }} as view_to_cart_rate,
    {{ safe_divide('sum(purchased)', 'sum(carted)') }} as cart_to_purchase_rate,
    {{ safe_divide('sum(purchased)', 'sum(viewed)') }} as view_to_purchase_rate
from combined
group by event_date, category_main
