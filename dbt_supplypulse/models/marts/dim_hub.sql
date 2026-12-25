{{ config(materialized='table') }}

select
    md5(location_id) as hub_key,
    location_id,
    hub_name,
    hub_type,
    city,
    country,
    lat::double precision as lat,
    lon::double precision as lon,
    timezone
from {{ ref('seed_hubs') }}
