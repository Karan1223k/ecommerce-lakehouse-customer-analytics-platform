-- mart_daily_kpis must add up to the facts it is built from.
with k as (select sum(orders) as orders, sum(revenue) as revenue, sum(views) as views from {{ ref('mart_daily_kpis') }}),
     o as (select count(*) as orders, sum(revenue) as revenue from {{ ref('fct_orders') }}),
     e as (select sum(case when event_type = 'view' then 1 else 0 end) as views from {{ ref('fct_events') }})
select * from k cross join o cross join e
where k.orders <> o.orders or abs(k.revenue - o.revenue) > 0.01 or k.views <> e.views
