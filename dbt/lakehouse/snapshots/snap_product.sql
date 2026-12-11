{#
  SCD2 history of product price, brand and category (D18).

  The query is written inline, not read from a view, so var('as_of') is applied on every run:
  the backfill runs this once per simulated day (--vars '{as_of: 2019-10-01}') and each run
  only sees products up to that day. The check strategy finds changes. updated_at = state_date
  makes valid_from the day the change was seen, not the day the snapshot ran.
#}
{% snapshot snap_product %}
{{ config(
    unique_key='product_id',
    strategy='check',
    check_cols=['price', 'brand', 'category_code'],
    updated_at='state_date',
    dbt_valid_to_current="cast('9999-12-31' as timestamp)",
) }}
select
    product_id,
    price,
    brand,
    category_code,
    category_main,
    category_id,
    cast(event_date as timestamp) as state_date
from {{ ref('int_product_daily_state') }}
where event_date <= cast('{{ var("as_of") }}' as date)
qualify row_number() over (partition by product_id order by event_date desc) = 1
{% endsnapshot %}
