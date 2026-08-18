-- The overlapping date range over which a pair can be fairly compared.
--
-- Direct plans only exist from 2013 (SEBI mandated them in Jan 2013), so the
-- two series in a pair almost never start together. Comparing each plan over
-- its own lifetime would confuse "the Regular plan is older" with "the Regular
-- plan is worse". The common window removes that confound.

with bounds as (

    select
        scheme_code,
        min(nav_date) as first_nav_date,
        max(nav_date) as last_nav_date,
        count(*)      as observation_count
    from {{ ref('stg_nav') }}
    group by scheme_code

),

paired as (

    select
        p.base_key,
        p.fund_label,
        p.direct_code,
        p.regular_code,
        d.observation_count as direct_observations,
        r.observation_count as regular_observations,
        -- The window both series actually cover.
        greatest(d.first_nav_date, r.first_nav_date) as window_start,
        least(d.last_nav_date,  r.last_nav_date)     as window_end
    from {{ ref('int_plan_pairs') }} p
    -- An inner join here is the coverage filter: a pair survives only if BOTH
    -- of its legs have ingested NAV history.
    join bounds d on d.scheme_code = p.direct_code
    join bounds r on r.scheme_code = p.regular_code

)

select
    *,
    {{ dbt.datediff('window_start', 'window_end', 'day') }} / 365.25 as window_years
from paired
where window_end > window_start
