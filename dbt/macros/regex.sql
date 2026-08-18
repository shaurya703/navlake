{#
  DuckDB and BigQuery both use RE2, so the *patterns* below are portable, but
  two things about them are not:

    - global replace: BigQuery's REGEXP_REPLACE is global; DuckDB's needs 'g'.
    - escaping: a backslash inside a BigQuery string literal is an escape, so
      \b becomes a backspace character unless the literal is raw (r'...').
      DuckDB follows the SQL standard and leaves backslashes alone.

  Wrapping both differences in one macro is what lets every model below run
  unchanged against either warehouse.
#}

{% macro re_replace(col, pattern, replacement=' ') %}
  {%- if target.type == 'bigquery' -%}
    regexp_replace({{ col }}, r'{{ pattern }}', '{{ replacement }}')
  {%- else -%}
    regexp_replace({{ col }}, '{{ pattern }}', '{{ replacement }}', 'g')
  {%- endif -%}
{% endmacro %}


{% macro re_contains(col, pattern) %}
  {%- if target.type == 'bigquery' -%}
    regexp_contains({{ col }}, r'{{ pattern }}')
  {%- else -%}
    regexp_matches({{ col }}, '{{ pattern }}')
  {%- endif -%}
{% endmacro %}
