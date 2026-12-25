-- Fails if simulated operational risk scores ever lose explicit provenance labeling.
select *
from {{ ref('fact_disruption_risk') }}
where is_simulated_outcome is distinct from true
   or provenance_summary is null
   or provenance_summary not in ('real_weather+simulated_ops', 'missing_weather+simulated_ops')
