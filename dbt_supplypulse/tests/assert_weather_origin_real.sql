-- Fails if fact_weather ever contains non-real data.
select *
from {{ ref('fact_weather') }}
where data_origin <> 'real'
   or is_simulated_outcome is distinct from false
