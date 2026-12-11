-- SCD2 product dimension from the snapshot: one row per product version.
-- The first version is open-ended to the past, so events before the first snapshot still
-- find a version.
with versions as (
    select
        dbt_scd_id as product_key,
        product_id,
        price as list_price,
        brand,
        category_code,
        category_main,
        category_id,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (partition by product_id order by dbt_valid_from) as version
    from {{ ref('snap_product') }}
)
select
    product_key,
    product_id,
    version,
    list_price,
    brand,
    category_code,
    {{ surrogate_key(['category_code']) }} as category_key,
    category_main,
    category_id,
    case when version = 1 then cast('1900-01-01' as timestamp) else dbt_valid_from end as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to = cast('9999-12-31' as timestamp) as is_current
from versions
