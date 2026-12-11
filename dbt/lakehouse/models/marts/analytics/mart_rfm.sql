-- RFM segmentation of every buyer, as of the day after the last order in the data.
--   R = days since last order (scored 5 = most recent), F = number of orders, M = revenue.
-- F uses fixed bands because most buyers have 1 order (quantiles would split ties randomly).
with base as (
    select
        user_id,
        max(order_date) as last_order_date,
        count(*) as frequency,
        cast(sum(revenue) as decimal(14, 2)) as monetary
    from {{ ref('fct_orders') }}
    group by user_id
),
as_of as (
    select cast({{ dbt.dateadd('day', 1, 'max(last_order_date)') }} as date) as as_of_date from base
),
scored as (
    select
        b.user_id,
        b.last_order_date,
        {{ dbt.datediff('b.last_order_date', 'a.as_of_date', 'day') }} as recency_days,
        b.frequency,
        b.monetary,
        ntile(5) over (order by b.last_order_date asc, b.user_id) as r_score,
        case when b.frequency >= 5 then 5 when b.frequency = 4 then 4 when b.frequency = 3 then 3
             when b.frequency = 2 then 2 else 1 end as f_score,
        ntile(5) over (order by b.monetary asc, b.user_id) as m_score
    from base b cross join as_of a
)
select
    *,
    case
        when r_score >= 4 and f_score >= 3 then 'Champions'
        when r_score >= 3 and f_score >= 2 then 'Loyal'
        when r_score >= 4 and f_score = 1 and m_score >= 4 then 'Promising big spenders'
        when r_score >= 4 and f_score = 1 then 'New customers'
        when r_score <= 2 and f_score >= 2 then 'At risk'
        when r_score <= 2 and m_score >= 4 then 'Lost big spenders'
        when r_score = 3 and f_score = 1 then 'Needs attention'
        else 'Hibernating'
    end as segment
from scored
