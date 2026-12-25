select
    event_id,
    schema_version,
    data_origin,
    source_provider,
    location_id,
    hub_name,
    country,
    lat,
    lon,
    observed_at,
    ingested_at,
    temp_c,
    relative_humidity_pct,
    wind_speed_kmh,
    wind_gust_kmh,
    precip_mm,
    pressure_msl_hpa,
    weather_code,
    severity_hint,
    event_date,
    batch_id
from {{ source('silver', 'weather_observations') }}
where data_origin = 'real'
