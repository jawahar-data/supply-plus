{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert'
    )
}}

select
    w.event_id,
    md5(w.location_id) as hub_key,
    to_char(w.event_date, 'YYYYMMDD')::integer as date_key,
    w.location_id,
    w.hub_name,
    w.country,
    w.lat,
    w.lon,
    w.source_provider,
    w.temp_c,
    w.relative_humidity_pct,
    w.wind_speed_kmh,
    w.wind_gust_kmh,
    w.precip_mm,
    w.pressure_msl_hpa,
    w.weather_code,
    w.severity_hint,
    w.observed_at,
    w.ingested_at,
    w.event_date,
    w.data_origin,
    false as is_simulated_outcome
from {{ ref('stg_weather_observations') }} w
{% if is_incremental() %}
where w.ingested_at >= coalesce((select max(ingested_at) from {{ this }}), '1970-01-01'::timestamptz)
{% endif %}
