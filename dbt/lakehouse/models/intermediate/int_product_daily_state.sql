{{ config(
    materialized='incremental',
    unique_key=['product_id', 'event_date'],
    incremental_strategy=('merge' if target.type == 'databricks' else 'delete+insert'),
) }}
-- One row per product per day it was seen: its attributes at the last event of that day.
-- Incremental, so each daily run only adds the new day.
select
    product_id,
    event_date,
    max_by(price, event_time) as price,
    max_by(brand, event_time) as brand,
    max_by(category_code, event_time) as category_code,
    max_by(category_main, event_time) as category_main,
    max_by(category_id, event_time) as category_id
from {{ ref('stg_events') }}
{% if is_incremental() %}
where event_date >= (select max(event_date) from {{ this }})
{% endif %}
group by product_id, event_date
