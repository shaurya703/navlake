{#
  Collapse a scheme name to a key that is identical for a fund's Direct and
  Regular plans, and different for every other fund.

  This is the whole matching problem in one expression. AMFI scheme names are
  free text entered by 50-odd fund houses over 20 years, so the same fund's two
  plans differ not only in the plan token but in punctuation, parenthetical
  asides, and "(formerly known as ...)" clauses that were added to one plan and
  not the other. Everything that can differ between the two plans has to go.

  This is a direct port of normalize_base() from the original pandas study, kept
  deliberately faithful so the warehouse result can be checked against it.
#}

{% macro normalize_base_key(col) %}
  {%- set lowered = 'lower(' ~ col ~ ')' -%}
  {#- drop "(erstwhile ...)" style asides -#}
  {%- set s1 = navlake.re_replace(lowered, '\\(.*?\\)') -%}
  {#- drop rename clauses, which appear on one plan and not the other -#}
  {%- set s2 = navlake.re_replace(s1, 'formerly.*$') -%}
  {#- the IDCW long-form, removed whole before its individual words are -#}
  {%- set s3 = navlake.re_replace(s2, 'income distribution( cum capital withdrawal)?') -%}
  {#- the plan/option vocabulary: exactly the tokens that differ between plans -#}
  {%- set s4 = navlake.re_replace(s3, '\\b(direct|regular|plan|growth|option|idcw|dividend|payout|reinvest\\w*|cum|appreciation)\\b') -%}
  {#- punctuation to space, then collapse -#}
  {%- set s5 = navlake.re_replace(s4, '[^a-z0-9]+') -%}
  {%- set s6 = navlake.re_replace(s5, '\\s+', ' ') -%}
  trim({{ s6 }})
{% endmacro %}


{#- Human-readable fund name: everything before the plan token. -#}
{% macro clean_fund_label(col) %}
  {%- set cut = navlake.re_replace(col, '(?i)\\s*[-\\s]*\\b(direct|regular)\\b.*$', '') -%}
  trim({{ cut }})
{% endmacro %}
