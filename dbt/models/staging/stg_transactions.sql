{{ config(materialized='incremental', unique_key='txn_id', incremental_strategy='delete+insert') }}

-- One business date of bronze transactions, typed, de-duplicated and converted to BRL.
with bronze as (
    select *
    from read_parquet('{{ var("lake") }}/bronze/transactions/ds={{ var("ds") }}/*.parquet')
),

deduped as (
    -- the source re-sends some records; keep one row per txn_id
    select *
    from bronze
    qualify row_number() over (partition by txn_id order by _ingested_at desc) = 1
)

select
    d.txn_id,
    d.customer_id,
    cast(d.txn_ts as timestamp)                    as txn_ts,
    cast(cast(d.txn_ts as timestamp) as date)      as txn_date,
    cast('{{ var("ds") }}' as date)                as delivered_ds,
    d.txn_type,
    cast(d.amount as decimal(18, 2))               as amount,
    d.currency,
    cast(round(d.amount * fx.rate_to_brl, 2) as decimal(18, 2)) as amount_brl,
    d.counterparty_country,
    cast(cast(d.txn_ts as timestamp) as date) < cast('{{ var("ds") }}' as date) as is_late,
    d._ingested_at
from deduped d
left join {{ ref('fx_rates') }} fx on fx.currency = d.currency
