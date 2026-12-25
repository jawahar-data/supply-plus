select
    event_id,
    alert_id,
    schema_version,
    data_origin,
    source_provider,
    location_id,
    hub_name,
    country,
    hub_lat,
    hub_lon,
    event_type,
    severity,
    headline,
    trigger_metric,
    trigger_value,
    threshold_value,
    effective_at,
    expires_at,
    ingested_at,
    event_date,
    batch_id
from {{ source('silver', 'weather_alerts') }}
where data_origin = 'real_derived'
