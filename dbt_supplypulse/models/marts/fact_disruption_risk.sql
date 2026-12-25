{{
    config(
        materialized='incremental',
        unique_key='disruption_risk_key',
        incremental_strategy='delete+insert'
    )
}}

-- Explainable Supply Chain Disruption Risk Score (0-100)
-- Grain: (hub_key, date_key, scenario)
-- Formula: 0.25*weather + 0.25*shipment_delay + 0.20*inventory_shortage
--          + 0.15*supplier_disruption + 0.15*warehouse_congestion
-- Escalation Override: Preserves the composite risk_score and risk_category unchanged,
--   while setting critical_supplier_escalation = true and elevating operational_priority
--   to at least HIGH whenever a critical Tier-1 supplier is halted.
--   Rationale: Pure upstream supplier hubs (e.g., HUB-TYO) have no local warehouses or
--   inbound shipments, so fixed 15% weighting dilutes a catastrophic Tier-1 halt to LOW.

with ops_spine as (
    select location_id, event_date, scenario from {{ ref('int_hub_shipment_risk') }}
    union
    select location_id, event_date, scenario from {{ ref('int_hub_inventory_risk') }}
    union
    select location_id, event_date, scenario from {{ ref('int_hub_supplier_risk') }}
    union
    select location_id, event_date, scenario from {{ ref('int_hub_warehouse_risk') }}
),

joined as (
    select
        sp.location_id,
        sp.event_date,
        sp.scenario,
        coalesce(wx.weather_data_status, 'missing') as weather_data_status,
        coalesce(wx.weather_severity_score, 0.00)::numeric(5, 2) as weather_severity_score,
        coalesce(sh.shipment_delay_score, 0.00)::numeric(5, 2) as shipment_delay_score,
        coalesce(inv.inventory_shortage_score, 0.00)::numeric(5, 2) as inventory_shortage_score,
        coalesce(sup.supplier_disruption_score, 0.00)::numeric(5, 2) as supplier_disruption_score,
        coalesce(wh.warehouse_congestion_score, 0.00)::numeric(5, 2) as warehouse_congestion_score,
        coalesce(sh.total_shipments, 0) as total_shipments,
        coalesce(sh.disrupted_shipments, 0) as disrupted_shipments,
        coalesce(sh.avg_positive_delay_min, 0.0) as avg_positive_delay_min,
        coalesce(inv.below_safety_stock_cnt, 0) as below_safety_stock_cnt,
        inv.min_days_of_supply,
        coalesce(sup.halted_suppliers, 0) as halted_suppliers,
        coalesce(sup.halted_critical_suppliers, 0) as halted_critical_suppliers,
        coalesce(sup.degraded_suppliers, 0) as degraded_suppliers,
        coalesce(wh.disrupted_warehouses, 0) as disrupted_warehouses,
        wh.min_throughput_pct,
        wx.max_wind_kmh,
        wx.max_precip_mm,
        coalesce(wx.alert_count, 0) as weather_alert_count
    from ops_spine sp
    left join {{ ref('int_hub_weather_daily') }} wx
        on sp.location_id = wx.location_id
       and sp.event_date = wx.event_date
    left join {{ ref('int_hub_shipment_risk') }} sh
        on sp.location_id = sh.location_id
       and sp.event_date = sh.event_date
       and sp.scenario = sh.scenario
    left join {{ ref('int_hub_inventory_risk') }} inv
        on sp.location_id = inv.location_id
       and sp.event_date = inv.event_date
       and sp.scenario = inv.scenario
    left join {{ ref('int_hub_supplier_risk') }} sup
        on sp.location_id = sup.location_id
       and sp.event_date = sup.event_date
       and sp.scenario = sup.scenario
    left join {{ ref('int_hub_warehouse_risk') }} wh
        on sp.location_id = wh.location_id
       and sp.event_date = wh.event_date
       and sp.scenario = wh.scenario
),

scored as (
    select
        *,
        least(
            100.00,
            greatest(
                0.00,
                round(
                    (
                        0.25 * weather_severity_score
                        + 0.25 * shipment_delay_score
                        + 0.20 * inventory_shortage_score
                        + 0.15 * supplier_disruption_score
                        + 0.15 * warehouse_congestion_score
                    )::numeric,
                    2
                )
            )
        )::numeric(5, 2) as risk_score,
        (halted_critical_suppliers > 0) as critical_supplier_escalation,
        (0.25 * weather_severity_score) as w_weather,
        (0.25 * shipment_delay_score) as w_delay,
        (0.20 * inventory_shortage_score) as w_inventory,
        (0.15 * supplier_disruption_score) as w_supplier,
        (0.15 * warehouse_congestion_score) as w_warehouse
    from joined
),

categorized as (
    select
        *,
        case
            when risk_score >= 75.00 then 'CRITICAL'
            when risk_score >= 50.00 then 'HIGH'
            when risk_score >= 25.00 then 'MODERATE'
            else 'LOW'
        end as risk_category
    from scored
)

select
    md5(location_id || '|' || event_date::text || '|' || scenario) as disruption_risk_key,
    md5(location_id) as hub_key,
    to_char(event_date, 'YYYYMMDD')::integer as date_key,
    location_id,
    event_date,
    scenario,
    weather_severity_score,
    shipment_delay_score,
    inventory_shortage_score,
    supplier_disruption_score,
    warehouse_congestion_score,
    risk_score,
    risk_category,
    critical_supplier_escalation,
    case
        when critical_supplier_escalation and risk_category in ('LOW', 'MODERATE') then 'HIGH'
        else risk_category
    end as operational_priority,
    case
        when critical_supplier_escalation
            then 'Critical Tier-1 supplier halted (' || halted_critical_suppliers::text || '); overrides low composite hub weighting.'
        else null
    end as escalation_reason,
    case
        when risk_score = 0.00 and not critical_supplier_escalation then 'none'
        when w_weather >= greatest(w_delay, w_inventory, w_supplier, w_warehouse) then 'weather_severity'
        when w_delay >= greatest(w_weather, w_inventory, w_supplier, w_warehouse) then 'shipment_delay'
        when w_inventory >= greatest(w_weather, w_delay, w_supplier, w_warehouse) then 'inventory_shortage'
        when w_supplier >= greatest(w_weather, w_delay, w_inventory, w_warehouse) then 'supplier_disruption'
        else 'warehouse_congestion'
    end as primary_driver,
    concat_ws(
        '; ',
        case
            when critical_supplier_escalation
                then 'ESCALATED: critical tier_1 supplier halted (count=' || halted_critical_suppliers::text || ')'
        end,
        case
            when weather_data_status = 'missing' then 'weather=missing (not treated as clear)'
            else 'weather=' || weather_severity_score::text || ' (alerts=' || weather_alert_count::text || ', wind=' || coalesce(max_wind_kmh::text, 'n/a') || 'kmh)'
        end,
        case when shipment_delay_score > 0 then 'shipment_delay=' || shipment_delay_score::text || ' (disrupted=' || disrupted_shipments::text || '/' || total_shipments::text || ', avg_delay=' || avg_positive_delay_min::text || 'm)' end,
        case when inventory_shortage_score > 0 then 'inventory_shortage=' || inventory_shortage_score::text || ' (below_safety=' || below_safety_stock_cnt::text || ', min_dos=' || coalesce(min_days_of_supply::text, 'n/a') || 'd)' end,
        case when supplier_disruption_score > 0 then 'supplier_disruption=' || supplier_disruption_score::text || ' (halted=' || halted_suppliers::text || ', degraded=' || degraded_suppliers::text || ')' end,
        case when warehouse_congestion_score > 0 then 'warehouse_congestion=' || warehouse_congestion_score::text || ' (disrupted=' || disrupted_warehouses::text || ', min_throughput=' || coalesce(min_throughput_pct::text, 'n/a') || '%)' end
    ) as contributing_factors,
    weather_data_status,
    true as is_simulated_outcome,
    case
        when weather_data_status = 'available' then 'real_weather+simulated_ops'
        else 'missing_weather+simulated_ops'
    end as provenance_summary,
    now() as scored_at
from categorized
