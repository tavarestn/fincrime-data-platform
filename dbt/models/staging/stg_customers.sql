{{ config(materialized='view') }}

-- The customer table as delivered for this business date (a full daily dump).
select
    customer_id,
    name,
    country,
    segment,
    risk_rating,
    cast(onboarded_at as timestamp) as onboarded_at,
    cast(updated_at as timestamp)   as updated_at
from read_parquet('{{ var("lake") }}/bronze/customers/ds={{ var("ds") }}/*.parquet')
