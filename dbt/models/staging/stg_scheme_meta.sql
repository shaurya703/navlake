-- Fund house and AMFI category, available only for schemes we actually fetched.
--
-- scheme_type is NOT trustworthy as delivered. The upstream API is scraped from
-- AMFI's published files and the scrape leaks: alongside the three legitimate
-- values it emits fund-house names ("IL&FS Mutual Fund") and, worse, raw
-- semicolon-delimited source rows ("135488;INF174K01Y15;-;Kotak FMP Series 180")
-- straight into the field. Roughly a fifth of schemes are affected. So the type
-- is validated here rather than trusted, and the invalid ones are labelled
-- instead of being silently bucketed as though they were real categories.

with source as (

    select * from {{ source('navlake_raw', 'dim_scheme') }}

),

typed as (

    select
        scheme_code,
        fund_house,
        scheme_category,
        scheme_type,

        scheme_type in (
            'Open Ended Schemes', 'Close Ended Schemes', 'Interval Fund Schemes'
        ) as scheme_type_is_valid,

        -- Only open-ended funds are comparable: close-ended and interval schemes
        -- have fixed maturities and lock-ins, so their NAV path reflects the
        -- structure as much as the fee. The original study drew the same line.
        scheme_type = 'Open Ended Schemes' as is_open_ended,

        case
            when lower(scheme_category) like '%equity%'
              or lower(scheme_category) like '%elss%'        then 'Equity'
            when lower(scheme_category) like '%debt%'
              or lower(scheme_category) like '%duration%'
              or lower(scheme_category) like '%bond%'
              or lower(scheme_category) like '%gilt%'
              or lower(scheme_category) like '%money market%' then 'Debt'
            when lower(scheme_category) like '%hybrid%'
              or lower(scheme_category) like '%balanced%'
              or lower(scheme_category) like '%solution%'     then 'Hybrid'
            else 'Other/Index'
        end as broad_category

    from source

)

select * from typed
