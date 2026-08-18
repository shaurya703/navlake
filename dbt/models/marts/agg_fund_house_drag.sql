-- League table by AMC. Ranked by median rather than mean so a single artefact
-- cannot move a fund house up or down the table.
select
    fund_house,
    count(*)                        as fund_count,
    round({{ navlake.median('drag_pp') }}, 4) as median_drag_pp,
    round(avg(drag_pp), 4)    as mean_drag_pp
from {{ ref('fct_plan_drag') }}
where not is_implausible
  and is_open_ended
  and fund_house is not null
group by fund_house
having count(*) >= 5
