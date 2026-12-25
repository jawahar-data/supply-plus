select
    event_id,
    schema_version,
    data_origin,
    simulation_seed,
    scenario,
    supplier_id,
    location_id,
    hub_name,
    country,
    hub_lat,
    hub_lon,
    specialty,
    event_type,
    capacity_pct,
    expected_delay_hours,
    status,
    event_ts,
    ingested_at,
    event_date,
    batch_id
from {{ source('silver', 'supplier_events') }}
where data_origin = 'simulated'
