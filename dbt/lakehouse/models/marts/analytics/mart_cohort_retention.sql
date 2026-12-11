-- Weekly buyer cohorts: of the customers whose first order was in week X, how many ordered
-- again N weeks later? Caveat: left-censored (anyone who bought before Oct 1 looks new).
with orders as (
    select
        o.user_id,
        cast({{ dbt.date_trunc('week', 'o.order_date') }} as date) as order_week,
        u.first_order_week as cohort_week
    from {{ ref('fct_orders') }} o
    join {{ ref('dim_user') }} u on u.user_id = o.user_id
),
activity as (
    select
        cohort_week,
        cast(floor({{ dbt.datediff('cohort_week', 'order_week', 'day') }} / 7) as int) as week_number,
        count(distinct user_id) as active_customers
    from orders
    group by 1, 2
),
cohort_size as (
    select cohort_week, active_customers as cohort_customers
    from activity where week_number = 0
)
select
    a.cohort_week,
    a.week_number,
    c.cohort_customers,
    a.active_customers,
    {{ safe_divide('a.active_customers', 'c.cohort_customers') }} as retention_rate
from activity a
join cohort_size c on c.cohort_week = a.cohort_week
