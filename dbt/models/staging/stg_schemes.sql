-- The full AMFI universe with the plan/option classification applied.
-- Every downstream matching decision reads from here.
with universe as (

    select
        scheme_code,
        scheme_name,
        isin_growth
    from {{ source('navlake_raw', 'scheme_universe') }}

),

classified as (

    select
        scheme_code,
        scheme_name,
        isin_growth,
        lower(scheme_name) as scheme_name_lower,

        -- Plan: who gets paid. Direct plans carry no distributor commission.
        case
            when lower(scheme_name) like '%direct%'  then 'Direct'
            when lower(scheme_name) like '%regular%' then 'Regular'
            else 'Unknown'
        end as plan_type,

        -- Option: only Growth plans are comparable. IDCW plans pay cash out of
        -- NAV, so a NAV-based return understates them and the comparison breaks.
        case
            when {{ navlake.re_contains(
                     'lower(scheme_name)',
                     '(idcw|dividend|income distribution|payout|reinvest|bonus|daily|weekly|fortnightly|monthly|quarterly|half yearly|annual dividend)'
                   ) }} then 'IDCW'
            when lower(scheme_name) like '%growth%' then 'Growth'
            else 'Unknown'
        end as option_type,

        {{ navlake.normalize_base_key('scheme_name') }} as base_key,
        {{ navlake.clean_fund_label('scheme_name') }} as fund_label

    from universe

)

select * from classified
