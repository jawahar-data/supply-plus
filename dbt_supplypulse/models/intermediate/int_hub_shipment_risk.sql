-- Uses the latest event per (shipment_id, scenario, event_date) so late-arriving
-- updates replace stale intermediate states deterministically.

with ranked as (
    select
        *,
        row_number() over (
            partition by shipment_id, scenario, event_date
            order by event_ts desc, ingested_at desc, event_id desc
        ) as rn
    from {{ ref('stg_shipment_events') }}
),

latest as (
    select * from ranked where rn = 1
),

-- Attribute each shipment to its destination hub (primary impact)
agg as (
    select
        dest_location_id as location_id,
        event_date,
        scenario,
        count(*) as total_shipments,
        count(*) filter (where event_type in ('delayed', 'customs_hold')) as disrupted_shipments,
        round(avg(greatest(delay_minutes, 0))::numeric, 1) as avg_positive_delay_min,
        max(greatest(delay_minutes, 0)) as max_delay_min
    from latest
    group by dest_location_id, event_date, scenario
)

select
    location_id,
    event_date,
    scenario,
    total_shipments,
    disrupted_shipments,
    avg_positive_delay_min,
    max_delay_min,
    least(
        100.0,
        greatest(
            0.0,
            round(
                (
                    0.50 * (disrupted_shipments::numeric / nullif(total_shipments, 0) * 100.0)
                    + 0.50 * least(100.0, (avg_positive_delay_min / 1440.0) * 100.0)
                )::numeric,
                2
            )
        )
    )::numeric(5, 2) as shipment_delay_score
from agg
