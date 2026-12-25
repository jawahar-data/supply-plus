{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert'
    )
}}

select
    s.event_id,
    s.shipment_id,
    s.route_id,
    md5(s.origin_location_id) as origin_hub_key,
    md5(s.dest_location_id) as dest_hub_key,
    md5(s.nearest_location_id) as nearest_hub_key,
    md5(s.supplier_id) as supplier_key,
    md5(s.sku_id) as product_key,
    to_char(s.event_date, 'YYYYMMDD')::integer as date_key,
    s.warehouse_id,
    s.origin_location_id,
    s.dest_location_id,
    s.nearest_location_id,
    s.nearest_hub_distance_km,
    s.supplier_id,
    s.sku_id,
    s.scenario,
    s.simulation_seed,
    s.quantity,
    s.event_type,
    s.carrier,
    s.planned_eta_ts,
    s.estimated_eta_ts,
    s.delay_minutes,
    (s.delay_minutes > 120 or s.event_type in ('delayed', 'customs_hold')) as is_sla_breached,
    s.current_lat,
    s.current_lon,
    s.event_ts,
    s.ingested_at,
    s.event_date,
    s.data_origin,
    true as is_simulated_outcome
from {{ ref('stg_shipment_events') }} s
{% if is_incremental() %}
where s.ingested_at >= coalesce((select max(ingested_at) from {{ this }}), '1970-01-01'::timestamptz)
{% endif %}
