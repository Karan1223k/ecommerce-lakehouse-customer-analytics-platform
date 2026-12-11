-- One row per calendar day of the dataset, with known events attached.
with digits as (
    select 0 as n union all select 1 union all select 2 union all select 3 union all select 4
    union all select 5 union all select 6 union all select 7 union all select 8 union all select 9
),
offsets as (
    select tens.n * 10 + ones.n as n from digits tens cross join digits ones
),
bounds as (
    select min(event_date) as first_day, max(event_date) as last_day from {{ ref('stg_events') }}
),
days as (
    select cast({{ dbt.dateadd('day', 'o.n', 'b.first_day') }} as date) as date_day
    from offsets o cross join bounds b
    where o.n <= {{ dbt.datediff('b.first_day', 'b.last_day', 'day') }}
)
select
    d.date_day,
    cast(extract(year from d.date_day) as int) as year,
    cast(extract(month from d.date_day) as int) as month,
    cast(extract(day from d.date_day) as int) as day_of_month,
    cast({{ day_of_week_iso('d.date_day') }} as int) as day_of_week,   -- 1 = Monday
    {{ day_name('d.date_day') }} as day_name,
    {{ day_of_week_iso('d.date_day') }} >= 6 as is_weekend,
    cast({{ dbt.date_trunc('week', 'd.date_day') }} as date) as week_start,
    cast({{ dbt.date_trunc('month', 'd.date_day') }} as date) as month_start,
    k.event_name is not null as is_known_event,
    k.event_name,
    k.event_type as known_event_type,
    coalesce(k.kpis_reliable, true) as kpis_reliable
from days d
left join {{ ref('known_events') }} k on k.event_date = d.date_day
