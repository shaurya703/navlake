-- A fund cannot be its own twin. If normalisation ever collapses a scheme onto
-- itself, drag would be exactly zero and would quietly dilute every aggregate.
select base_key, direct_code, regular_code
from {{ ref('fct_plan_drag') }}
where direct_code = regular_code
