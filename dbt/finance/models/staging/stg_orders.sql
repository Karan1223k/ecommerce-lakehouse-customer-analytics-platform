select
    order_id,
    user_id,
    order_time,
    order_date,
    items,
    distinct_products,
    revenue,
    order_number,
    is_first_order
from {{ source('raw', 'orders') }}
