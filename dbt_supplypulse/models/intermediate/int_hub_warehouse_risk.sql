-- Latest warehouse status per (warehouse_id, scenario, event_date) -> hub warehouse congestion score.

with ranked as (
    select
        *,
        row_number() over (
            partition by warehouse_id, scenario, event_date
            order by event_ts desc, ingested_at desc, event_id desc
        ) as rn
    from {{ ref('stg_warehouse_events') }}
),

scored as (
    select
        location_id,
        event_date,
        scenario,
        warehouse_id,
        status,
        throughput_pct,
        dock_utilization_pct,
        least(
            100.0,
            greatest(
                0.0,
                case status
                    when 'disrupted' then greatest(75.0, (100.0 - throughput_pct))
                    when 'congested' then greatest(45.0, 0.6 * (100.0 - throughput_pct) + 0.4 * greatest(0.0, dock_utilization_pct - 50.0) * 2.0)
                    else greatest(0.0, 0.5 * (100.0 - throughput_pct) + 0.5 * greatest(0.0, dock_utilization_pct - 80.0) * 2.0)
                end
            )
        ) as wh_risk
    from ranked
    where rn = 1
)

select
    location_id,
    event_date,
    scenario,
    count(*) as warehouse_count,
    count(*) filter (where status = 'disrupted') as disrupted_warehouses,
    round(min(throughput_pct)::numeric, 1) as min_throughput_pct,
    round(max(dock_utilization_pct)::numeric, 1) as max_dock_utilization_pct,
    round(max(wh_risk)::numeric, 2)::numeric(5, 2) as warehouse_congestion_score
from scored
group by location_id, event_date, scenario
