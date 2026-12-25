-- Aggregates REAL Open-Meteo observations + REAL-DERIVED alerts per (location_id, event_date).
-- Produces deterministic weather_severity_score in [0, 100].

with obs_daily as (
    select
        location_id,
        event_date,
        count(*) as obs_count,
        max(temp_c) as max_temp_c,
        max(coalesce(wind_gust_kmh, wind_speed_kmh, 0)) as max_wind_kmh,
        max(coalesce(precip_mm, 0)) as max_precip_mm,
        min(coalesce(pressure_msl_hpa, 1013.25)) as min_pressure_hpa,
        max(
            case severity_hint
                when 'extreme' then 100
                when 'severe' then 80
                when 'moderate' then 55
                when 'minor' then 25
                else 0
            end
        ) as obs_hint_score
    from {{ ref('stg_weather_observations') }}
    group by location_id, event_date
),

alerts_daily as (
    select
        location_id,
        event_date,
        count(*) as alert_count,
        max(
            case severity
                when 'extreme' then 100
                when 'severe' then 80
                when 'moderate' then 55
                when 'minor' then 25
                else 0
            end
        ) as alert_severity_score
    from {{ ref('stg_weather_alerts') }}
    group by location_id, event_date
)

select
    coalesce(o.location_id, a.location_id) as location_id,
    coalesce(o.event_date, a.event_date) as event_date,
    coalesce(o.obs_count, 0) as obs_count,
    coalesce(a.alert_count, 0) as alert_count,
    o.max_temp_c,
    o.max_wind_kmh,
    o.max_precip_mm,
    o.min_pressure_hpa,
    least(
        100.0,
        greatest(
            0.0,
            greatest(
                coalesce(o.obs_hint_score, 0),
                coalesce(a.alert_severity_score, 0),
                -- Continuous observation hazard fallback when no discrete alert threshold is crossed
                case when coalesce(o.max_wind_kmh, 0) >= 30 then least(70.0, (o.max_wind_kmh - 20.0) * 1.4) else 0.0 end,
                case when coalesce(o.max_precip_mm, 0) >= 2 then least(75.0, o.max_precip_mm * 3.0) else 0.0 end,
                case when coalesce(o.max_temp_c, 0) >= 35 then least(65.0, (o.max_temp_c - 32.0) * 5.0) else 0.0 end
            )
        )
    )::numeric(5, 2) as weather_severity_score,
    case
        when coalesce(o.obs_count, 0) > 0 or coalesce(a.alert_count, 0) > 0 then 'available'
        else 'missing'
    end as weather_data_status
from obs_daily o
full outer join alerts_daily a
    on o.location_id = a.location_id
   and o.event_date = a.event_date
