select
    event_id,
    order_id,
    user_id,
    event_time,
    event_date,
    product_id,
    coalesce(category_main, 'unknown') as category_main,
    brand,
    price
from {{ source('raw', 'order_lines') }}
