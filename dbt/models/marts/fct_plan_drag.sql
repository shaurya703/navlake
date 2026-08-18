-- One row per fund: the annual commission drag borne by its Regular plan.
--
-- Both plans of a fund hold an identical portfolio, so the gap between their
-- realised returns over the same window is not skill, luck, or risk -- it is the
-- recurring distributor commission. That is the entire premise of the measure.

with legs as (

    select * from {{ ref('int_pair_leg_returns') }}

),

pivoted as (

    select
        base_key,
        max(case when plan_type = 'Direct'  then cagr       end) as direct_cagr,
        max(case when plan_type = 'Regular' then cagr       end) as regular_cagr,
        max(case when plan_type = 'Direct'  then start_date end) as window_start,
        max(case when plan_type = 'Direct'  then end_date   end) as window_end,
        max(case when plan_type = 'Direct'  then years      end) as window_years
    from legs
    group by base_key

),

joined as (

    select
        p.base_key,
        w.fund_label                as fund_name,
        w.direct_code,
        w.regular_code,
        m.fund_house,
        m.scheme_category,
        m.broad_category,
        m.scheme_type,
        coalesce(m.is_open_ended, false)        as is_open_ended,
        coalesce(m.scheme_type_is_valid, false) as scheme_type_is_valid,
        p.window_start,
        p.window_end,
        p.window_years,
        p.direct_cagr,
        p.regular_cagr,
        (p.direct_cagr - p.regular_cagr) * 100.0 as drag_pp
    from pivoted p
    join {{ ref('int_pair_windows') }} w on w.base_key = p.base_key
    -- Metadata comes from the Direct leg; both legs carry identical fund-house
    -- and category values, so either would do.
    left join {{ ref('stg_scheme_meta') }} m on m.scheme_code = w.direct_code
    where p.direct_cagr is not null
      and p.regular_cagr is not null

)

select
    *,
    -- A Regular plan cannot plausibly cost more than ~10pp/yr. Rows beyond that
    -- are data artefacts (a plan that changed NAV basis, a stale series), and
    -- they are flagged in place rather than deleted, so the count of them stays
    -- visible instead of becoming a silent gap.
    abs(drag_pp) > {{ var('implausible_drag_pp') }} as is_implausible,
    drag_pp > 0 as direct_wins
from joined
