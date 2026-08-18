-- Match each fund's Direct-Growth plan to its Regular-Growth twin.
--
-- The matching rule is deliberately conservative: a base key qualifies only if
-- it resolves to exactly one Direct-Growth scheme AND exactly one Regular-Growth
-- scheme. Fund houses reuse names across series ("... Series IV"), so a key with
-- two candidates on either side is genuinely ambiguous and is dropped rather
-- than guessed at. Correctness over coverage -- a wrong pair does not produce a
-- missing number, it produces a plausible and wrong one.

with growth_plans as (

    select *
    from {{ ref('stg_schemes') }}
    where option_type = 'Growth'
      and plan_type in ('Direct', 'Regular')
      and base_key <> ''

),

direct_side as (
    select
        base_key,
        min(scheme_code) as direct_code,
        min(fund_label)  as fund_label,
        count(*)         as n_candidates
    from growth_plans
    where plan_type = 'Direct'
    group by base_key
),

regular_side as (
    select
        base_key,
        min(scheme_code) as regular_code,
        count(*)         as n_candidates
    from growth_plans
    where plan_type = 'Regular'
    group by base_key
)

select
    d.base_key,
    d.fund_label,
    d.direct_code,
    r.regular_code
from direct_side d
join regular_side r
    on d.base_key = r.base_key
where d.n_candidates = 1
  and r.n_candidates = 1
