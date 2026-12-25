-- Fails if any hub with a halted Tier-1 supplier lacks critical_supplier_escalation=true,
-- escalation_reason, or elevated operational_priority (HIGH/CRITICAL).
with halted_t1_hubs as (
    select
        location_id,
        event_date,
        scenario
    from {{ ref('int_hub_supplier_risk') }}
    where halted_critical_suppliers > 0
)

select
    h.location_id,
    h.event_date,
    h.scenario,
    f.risk_score,
    f.risk_category,
    f.critical_supplier_escalation,
    f.operational_priority,
    f.escalation_reason
from halted_t1_hubs h
left join {{ ref('fact_disruption_risk') }} f
    on h.location_id = f.location_id
   and h.event_date = f.event_date
   and h.scenario = f.scenario
where f.critical_supplier_escalation is distinct from true
   or f.operational_priority not in ('HIGH', 'CRITICAL')
   or f.escalation_reason is null
