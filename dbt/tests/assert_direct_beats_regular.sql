-- The finding this pipeline exists to reproduce.
--
-- A Direct plan holds the identical portfolio to its Regular twin and charges
-- no distributor commission, so it must out-earn it in the overwhelming
-- majority of funds. The original pandas study measured 99%. If a change to the
-- pairing or window logic silently breaks that, the number will move -- and this
-- test is what catches it.
--
-- The threshold is 95%, not 99%: the point is to catch a regression that breaks
-- the relationship, not to freeze one particular run's result.

with summary as (
    select
        count(*) as total_funds,
        sum(case when direct_wins then 1 else 0 end) as direct_wins
    from {{ ref('fct_plan_drag') }}
    where not is_implausible
      -- Same population the finding was measured on: open-ended funds only.
      and is_open_ended
)

select
    total_funds,
    direct_wins,
    direct_wins * 100.0 / total_funds as pct_direct_wins
from summary
where direct_wins * 100.0 / total_funds < 95.0
