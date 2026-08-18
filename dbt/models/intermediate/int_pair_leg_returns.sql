-- Annualised return of each leg of each pair, over the pair's common window.
--
-- The pandas original looped over pairs and sliced a Series per fund. The
-- set-based equivalent unpivots the pairs into one row per leg, joins the NAV
-- fact once, and picks each leg's first and last in-window observation with a
-- pair of row_number() windows. One pass over the fact table instead of ~2,000
-- individual slices.

with eligible as (

    select *
    from {{ ref('int_pair_windows') }}
    where window_years >= {{ var('min_window_years') }}

),

legs as (

    select base_key, 'Direct'  as plan_type, direct_code  as scheme_code,
           window_start, window_end
    from eligible
    union all
    select base_key, 'Regular' as plan_type, regular_code as scheme_code,
           window_start, window_end
    from eligible

),

in_window as (

    select
        l.base_key,
        l.plan_type,
        n.nav_date,
        n.nav,
        row_number() over (
            partition by l.base_key, l.plan_type order by n.nav_date asc
        ) as rn_first,
        row_number() over (
            partition by l.base_key, l.plan_type order by n.nav_date desc
        ) as rn_last
    from legs l
    join {{ ref('stg_nav') }} n
        on  n.scheme_code = l.scheme_code
        and n.nav_date   >= l.window_start
        and n.nav_date   <= l.window_end

),

endpoints as (

    select
        base_key,
        plan_type,
        max(case when rn_first = 1 then nav_date end) as start_date,
        max(case when rn_first = 1 then nav      end) as start_nav,
        max(case when rn_last  = 1 then nav_date end) as end_date,
        max(case when rn_last  = 1 then nav      end) as end_nav
    from in_window
    where rn_first = 1 or rn_last = 1
    group by base_key, plan_type

)

select
    base_key,
    plan_type,
    start_date,
    end_date,
    start_nav,
    end_nav,
    {{ dbt.datediff('start_date', 'end_date', 'day') }} / 365.25 as years,
    -- CAGR. Guarded against a zero-length window and a non-positive start NAV,
    -- either of which would make the exponent undefined rather than merely wrong.
    case
        when start_nav > 0
         and {{ dbt.datediff('start_date', 'end_date', 'day') }} > 0
        then power(
                cast(end_nav as {{ dbt.type_float() }}) / cast(start_nav as {{ dbt.type_float() }}),
                365.25 / {{ dbt.datediff('start_date', 'end_date', 'day') }}
             ) - 1
    end as cagr
from endpoints
