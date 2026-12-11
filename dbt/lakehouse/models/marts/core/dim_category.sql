-- One row per category code, split into its levels ("electronics.audio.headphone").
select distinct
    {{ surrogate_key(['category_code']) }} as category_key,
    category_code,
    category_main,
    coalesce(nullif({{ dbt.split_part('category_code', "'.'", 2) }}, ''), category_main) as category_sub,
    coalesce(nullif({{ dbt.split_part('category_code', "'.'", 3) }}, ''),
             nullif({{ dbt.split_part('category_code', "'.'", 2) }}, ''), category_main) as category_leaf
from {{ ref('stg_events') }}
