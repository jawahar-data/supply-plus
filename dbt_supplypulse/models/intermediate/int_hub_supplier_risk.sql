-- Latest supplier status per (supplier_id, scenario, event_date) -> hub supplier disruption score.
-- Joins seed_suppliers to detect halted Tier-1 (critical) suppliers for escalation flagging.

with ranked as (
    select
        *,
        row_number() over (
            partition by supplier_id, scenario, event_date
            order by event_ts desc, ingested_at desc, event_id desc
        ) as rn
    from {{ ref('stg_supplier_events') }}
),

scored as (
    select
        r.location_id,
        r.event_date,
        r.scenario,
        r.supplier_id,
        s.tier,
        r.status,
        r.capacity_pct,
        r.expected_delay_hours,
        (s.tier = 'tier_1' and r.status = 'halted') as is_critical_halted,
        least(
            100.0,
            greatest(
                0.0,
                case r.status
                    when 'halted' then greatest(90.0, 100.0 - r.capacity_pct)
                    when 'degraded' then greatest(50.0, 100.0 - r.capacity_pct, least(100.0, r.expected_delay_hours * 0.75))
                    else greatest(0.0, 100.0 - r.capacity_pct)
                end
            )
        ) as sup_risk
    from ranked r
    left join {{ ref('seed_suppliers') }} s
        on r.supplier_id = s.supplier_id
    where r.rn = 1
)

select
    location_id,
    event_date,
    scenario,
    count(*) as supplier_count,
    count(*) filter (where status = 'halted') as halted_suppliers,
    count(*) filter (where is_critical_halted) as halted_critical_suppliers,
    count(*) filter (where status = 'degraded') as degraded_suppliers,
    round(min(capacity_pct)::numeric, 1) as min_capacity_pct,
    max(expected_delay_hours) as max_delay_hours,
    round(max(sup_risk)::numeric, 2)::numeric(5, 2) as supplier_disruption_score
from scored
group by location_id, event_date, scenario
