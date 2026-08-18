-- Drag rolled up to AMFI's broad asset classes.
-- Equity funds carry the highest commissions, which is also where investors hold
-- the longest horizons -- so it compounds worst exactly where it hurts most.
select
    broad_category,
    count(*)                                          as fund_count,
    sum(case when direct_wins then 1 else 0 end)      as funds_where_direct_wins,
    round(
        sum(case when direct_wins then 1.0 else 0.0 end) / count(*) * 100, 2
    )                                                 as pct_direct_wins,
    round(avg(drag_pp), 4)                   as mean_drag_pp,
    round({{ navlake.median('drag_pp') }}, 4)                as median_drag_pp,
    round(min(drag_pp), 4)                   as min_drag_pp,
    round(max(drag_pp), 4)                   as max_drag_pp
from {{ ref('fct_plan_drag') }}
where not is_implausible
  and is_open_ended
group by broad_category
