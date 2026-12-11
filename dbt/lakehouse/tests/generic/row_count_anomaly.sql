{#
  Flags days whose row count is more than `threshold` away from the average of the previous
  `history` normal days. Known events (seed known_events) are skipped and left out of the
  baseline, like the Silver quality gate (D19, D47). Use with severity: warn.
#}
{% test row_count_anomaly(model, date_column, threshold=0.4, history=7) %}
with daily as (
    select {{ date_column }} as d, count(*) as n
    from {{ model }}
    where {{ date_column }} not in (select event_date from {{ ref('known_events') }})
    group by {{ date_column }}
),
baseline as (
    select
        d,
        n,
        avg(n) over (order by d rows between {{ history }} preceding and 1 preceding) as avg_n,
        count(*) over (order by d rows between {{ history }} preceding and 1 preceding) as days
    from daily
)
select d, n, avg_n, (n - avg_n) / avg_n as change
from baseline
where days = {{ history }} and abs(n - avg_n) / avg_n > {{ threshold }}
{% endtest %}
