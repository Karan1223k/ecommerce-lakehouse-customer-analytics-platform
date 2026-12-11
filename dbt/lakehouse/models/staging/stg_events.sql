-- One row per event, from silver.events. Light renaming only: the cleaning happened in Silver.
select
    event_id,
    event_time,
    event_date,
    event_type,
    product_id,
    category_id,
    category_code,
    category_main,
    brand,
    cast(price as decimal(12, 2)) as price,
    user_id,
    user_session,
    {{ surrogate_key(['user_id', 'user_session']) }} as session_key,
    _silver_loaded_at as loaded_at
from {{ source('silver', 'events') }}
