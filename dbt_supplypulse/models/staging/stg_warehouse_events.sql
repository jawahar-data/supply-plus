select
    event_id,
    schema_version,
    data_origin,
    simulation_seed,
    scenario,
    warehouse_id,
    location_id,
    hub_name,
    country,
    hub_lat,
    hub_lon,
    event_type,
    throughput_pct,
    dock_utilization_pct,
    status,
    event_ts,
    ingested_at,
    event_date,
    batch_id
from {{ source('silver', 'warehouse_events') }}
where data_origin = 'simulated'
