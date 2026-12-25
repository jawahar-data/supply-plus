{{ config(materialized='table') }}

select
    md5(s.supplier_id) as supplier_key,
    s.supplier_id,
    s.supplier_name,
    s.tier,
    s.specialty,
    s.location_id,
    md5(s.location_id) as hub_key,
    s.base_lead_time_days::integer as base_lead_time_days,
    s.data_origin
from {{ ref('seed_suppliers') }} s
