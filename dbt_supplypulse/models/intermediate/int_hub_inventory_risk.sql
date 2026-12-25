-- Latest inventory snapshot per (warehouse_id, sku_id, scenario, event_date) -> hub shortage score.

with ranked as (
    select
        *,
        row_number() over (
            partition by warehouse_id, sku_id, scenario, event_date
            order by snapshot_ts desc, ingested_at desc, event_id desc
        ) as rn
    from {{ ref('stg_inventory_snapshots') }}
),

sku_scores as (
    select
        location_id,
        event_date,
        scenario,
        sku_id,
        days_of_supply,
        available_qty,
        safety_stock,
        case
            when days_of_supply <= 1.5 then 100.0
            when days_of_supply <= 3.0 then 80.0
            when days_of_supply <= 5.0 then 60.0
            when days_of_supply <= 8.0 then 35.0
            when days_of_supply <= 10.0 then 15.0
            else 0.0
        end as base_sku_risk
    from ranked
    where rn = 1
),

agg as (
    select
        location_id,
        event_date,
        scenario,
        count(*) as sku_count,
        count(*) filter (where available_qty < safety_stock) as below_safety_stock_cnt,
        round(min(days_of_supply)::numeric, 2) as min_days_of_supply,
        round(avg(base_sku_risk)::numeric, 2) as avg_sku_risk,
        round(max(base_sku_risk)::numeric, 2) as max_sku_risk
    from sku_scores
    group by location_id, event_date, scenario
)

select
    location_id,
    event_date,
    scenario,
    sku_count,
    below_safety_stock_cnt,
    min_days_of_supply,
    least(
        100.0,
        greatest(
            0.0,
            round((0.60 * avg_sku_risk + 0.40 * max_sku_risk)::numeric, 2)
        )
    )::numeric(5, 2) as inventory_shortage_score
from agg
