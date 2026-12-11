{# Small helpers so the same SQL runs on Databricks (dev) and DuckDB (ci). #}

{% macro surrogate_key(columns) -%}
    md5(concat_ws('|', {%- for c in columns %} coalesce(cast({{ c }} as string), '_null_'){{ "," if not loop.last }}{%- endfor %}))
{%- endmacro %}

{% macro day_of_week_iso(d) -%}{{ adapter.dispatch('day_of_week_iso')(d) }}{%- endmacro %}
{% macro default__day_of_week_iso(d) -%}extract(dayofweek_iso from {{ d }}){%- endmacro %}
{% macro duckdb__day_of_week_iso(d) -%}isodow({{ d }}){%- endmacro %}

{% macro day_name(d) -%}{{ adapter.dispatch('day_name')(d) }}{%- endmacro %}
{% macro default__day_name(d) -%}date_format({{ d }}, 'EEEE'){%- endmacro %}
{% macro duckdb__day_name(d) -%}dayname({{ d }}){%- endmacro %}

{% macro safe_divide(n, d) -%}
    cast({{ n }} as double) / nullif(cast({{ d }} as double), 0)
{%- endmacro %}
