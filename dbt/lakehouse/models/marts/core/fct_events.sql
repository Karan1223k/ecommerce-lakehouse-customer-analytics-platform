{{ config(
    materialized='incremental',
    unique_key=['event_id', 'event_date'],
    incremental_strategy=('merge' if target.type == 'databricks' else 'delete+insert'),
    liquid_clustered_by=['event_date', 'event_type'],
) }}
-- One row per event, linked to the product version that was valid at the time (SCD2 lookup).
-- Revenue always uses the event's own price (D18). Incremental: only new Silver rows.
-- event_date is in the key so the MERGE only has to look at that day's files, not all 110M rows.
with events as (
    select * from {{ ref('stg_events') }}
    {% if is_incremental() %}
    where loaded_at > (select max(loaded_at) from {{ this }})
    {% endif %}
)
select
    e.event_id,
    e.event_time,
    e.event_date,
    e.event_type,
    e.user_id,
    e.session_key,
    e.user_session,
    e.product_id,
    p.product_key,
    {{ surrogate_key(['e.category_code']) }} as category_key,
    e.category_main,
    e.brand,
    e.price,
    case when e.event_type = 'purchase' then e.price else 0 end as revenue,
    e.loaded_at
from events e
left join {{ ref('dim_product') }} p
    on p.product_id = e.product_id
   and e.event_time >= p.valid_from
   and e.event_time < p.valid_to
