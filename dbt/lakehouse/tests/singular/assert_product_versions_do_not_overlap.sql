-- SCD2: each product has exactly one current version and its versions never overlap.
with ordered as (
    select
        product_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by product_id order by valid_from) as next_from
    from {{ ref('dim_product') }}
),
current_versions as (
    select product_id, sum(case when is_current then 1 else 0 end) as n_current
    from {{ ref('dim_product') }}
    group by product_id
)
select product_id, 'overlap or gap' as problem from ordered
where next_from is not null and valid_to <> next_from
union all
select product_id, 'not exactly one current version' from current_versions where n_current <> 1
