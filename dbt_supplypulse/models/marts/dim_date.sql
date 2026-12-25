{{ config(materialized='table') }}

with spine as (
    select generate_series('2026-01-01'::date, '2027-12-31'::date, interval '1 day')::date as full_date
)

select
    to_char(full_date, 'YYYYMMDD')::integer as date_key,
    full_date,
    extract(year from full_date)::integer as year,
    extract(quarter from full_date)::integer as quarter,
    extract(month from full_date)::integer as month,
    to_char(full_date, 'Mon') as month_short,
    extract(day from full_date)::integer as day_of_month,
    extract(isodow from full_date)::integer as iso_day_of_week,
    (extract(isodow from full_date) in (6, 7)) as is_weekend
from spine
