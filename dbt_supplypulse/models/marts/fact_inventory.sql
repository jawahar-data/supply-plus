{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert'
    )
}}

select
    i.event_id,
    md5(i.location_id) as hub_key,
    md5(i.sku_id) as product_key,
    to_char(i.event_date, 'YYYYMMDD')::integer as date_key,
    i.warehouse_id,
    i.location_id,
    i.sku_id,
    i.scenario,
    i.simulation_seed,
    i.on_hand_qty,
    i.reserved_qty,
    i.available_qty,
    i.reorder_point,
    i.safety_stock,
    i.avg_daily_demand,
    i.days_of_supply,
    (i.available_qty < i.safety_stock) as is_below_safety_stock,
    (i.available_qty <= i.reorder_point) as is_below_reorder_point,
    i.snapshot_ts,
    i.ingested_at,
    i.event_date,
    i.data_origin,
    true as is_simulated_outcome
from {{ ref('stg_inventory_snapshots') }} i
{% if is_incremental() %}
where i.ingested_at >= coalesce((select max(ingested_at) from {{ this }}), '1970-01-01'::timestamptz)
{% endif %}
