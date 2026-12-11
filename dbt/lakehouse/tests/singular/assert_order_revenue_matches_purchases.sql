-- Total order revenue must equal the sum of all purchase prices: no purchase lost or counted twice.
with a as (select sum(revenue) as orders_revenue from {{ ref('fct_orders') }}),
     b as (select sum(price) as purchase_revenue from {{ ref('stg_events') }} where event_type = 'purchase')
select * from a cross join b
where abs(coalesce(orders_revenue, 0) - coalesce(purchase_revenue, 0)) > 0.01
