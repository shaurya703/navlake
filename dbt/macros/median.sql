{#
  DuckDB has an exact median(); BigQuery has no MEDIAN aggregate at all and the
  idiomatic replacement is APPROX_QUANTILES. Hiding that behind one macro keeps
  the mart SQL identical across both targets.

  The BigQuery form is approximate by construction. For a league table over
  ~2,000 funds that is well inside the noise of the measurement itself, but it
  is a real difference and worth knowing about rather than discovering later.
#}
{% macro median(col) %}
  {%- if target.type == 'bigquery' -%}
    approx_quantiles({{ col }}, 2)[offset(1)]
  {%- else -%}
    median({{ col }})
  {%- endif -%}
{% endmacro %}
