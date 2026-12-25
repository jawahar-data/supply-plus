{{ config(materialized='table') }}

select
    md5(sku_id) as product_key,
    sku_id,
    product_name,
    category,
    criticality,
    unit_cost_usd::numeric(10, 2) as unit_cost_usd,
    avg_daily_demand::numeric(10, 2) as avg_daily_demand,
    data_origin
from {{ ref('seed_products') }}
