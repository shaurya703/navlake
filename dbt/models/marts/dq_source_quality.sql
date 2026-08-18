-- A standing report on how much of the upstream feed is malformed.
--
-- This exists because the pipeline found something. scheme_type is documented
-- as a three-value field, and it is not: the upstream scrape leaks fund-house
-- names and raw semicolon-delimited source rows into it. That is invisible if
-- you only look at the funds you kept, and it silently shrinks the comparable
-- population if you do not.
--
-- Publishing the number as a model rather than asserting it in a test is
-- deliberate: this is an upstream defect that we do not control and cannot fix,
-- so the pipeline should track it over time, not fail every night because of it.

with meta as (
    select * from {{ ref('stg_scheme_meta') }}
),

overall as (
    select
        'scheme_type' as field_name,
        count(*)      as total_rows,
        sum(case when scheme_type_is_valid then 0 else 1 end) as malformed_rows,
        count(distinct case when not scheme_type_is_valid then scheme_type end)
                      as distinct_malformed_values
    from meta
)

select
    field_name,
    total_rows,
    malformed_rows,
    distinct_malformed_values,
    round(malformed_rows * 100.0 / total_rows, 2) as malformed_pct,
    -- The shape of the corruption, which tells you which upstream bug it is.
    (select count(*) from meta
      where not scheme_type_is_valid and scheme_type like '%;%')     as looks_like_raw_csv_row,
    (select count(*) from meta
      where not scheme_type_is_valid and scheme_type not like '%;%') as looks_like_wrong_field
from overall
