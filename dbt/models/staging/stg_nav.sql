-- Typed, non-negative daily NAV observations.
-- The Spark job already enforced these invariants; restating them here is cheap
-- insurance against a hand-loaded partition bypassing that job.
select
    scheme_code,
    nav_date,
    nav,
    nav_year
from {{ source('navlake_raw', 'fact_nav') }}
where nav > 0
  and nav_date is not null
