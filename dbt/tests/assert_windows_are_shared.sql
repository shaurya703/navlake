-- A pair's window must genuinely be covered by both legs. If a leg's measured
-- return period escapes its declared window, the two returns are not comparable
-- and the drag is meaningless.
select
    l.base_key,
    l.plan_type,
    l.start_date,
    l.end_date,
    w.window_start,
    w.window_end
from {{ ref('int_pair_leg_returns') }} l
join {{ ref('int_pair_windows') }} w on w.base_key = l.base_key
where l.start_date < w.window_start
   or l.end_date   > w.window_end
