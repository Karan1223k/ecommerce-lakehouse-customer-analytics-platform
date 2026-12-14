-- New + returning customer revenue has to add up to the total every day.
select order_date
from {{ ref('fin_daily_revenue') }}
where new_customer_revenue + returning_customer_revenue != revenue
