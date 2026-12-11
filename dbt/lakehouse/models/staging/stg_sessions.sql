-- One row per visit, from silver.sessions.
select
    {{ surrogate_key(['user_id', 'user_session']) }} as session_key,
    user_id,
    user_session,
    session_start,
    session_end,
    session_date,
    duration_seconds,
    n_events,
    n_views,
    n_carts,
    n_purchases,
    n_products,
    cast(revenue as decimal(14, 2)) as revenue,
    is_converted
from {{ source('silver', 'sessions') }}
