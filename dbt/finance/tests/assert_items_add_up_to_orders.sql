-- Over the whole history, item prices have to add up to order revenue exactly.
-- (Per day they can differ a little: an order that runs past midnight is dated by its first item.)
select 1
from (select sum(revenue) as r from {{ ref('stg_orders') }}) o
cross join (select sum(price) as r from {{ ref('stg_order_lines') }}) l
where o.r != l.r
