{{ config(materialized='incremental', unique_key='txn_id', incremental_strategy='delete+insert') }}

-- Each transaction with the customer's risk rating as it was at the moment of the transaction.
with versions as (
    select
        *,
        -- the first version we hold also covers the time before the history started
        case when row_number() over (partition by customer_id order by dbt_valid_from) = 1
             then timestamp '1900-01-01' else dbt_valid_from end as valid_from,
        coalesce(dbt_valid_to, timestamp '9999-12-31') as valid_to
    from {{ ref('customers_snapshot') }}
)

select
    t.txn_id,
    t.customer_id,
    t.txn_ts,
    t.txn_date,
    t.delivered_ds,
    t.txn_type,
    t.amount,
    t.currency,
    t.amount_brl,
    t.counterparty_country,
    t.is_late,
    v.risk_rating as customer_risk_at_txn,
    v.segment     as customer_segment,
    v.country     as customer_country
from {{ ref('stg_transactions') }} t
left join versions v
    on v.customer_id = t.customer_id
   and t.txn_ts >= v.valid_from
   and t.txn_ts <  v.valid_to
{% if is_incremental() %}
where t.delivered_ds = cast('{{ var("ds") }}' as date)
{% endif %}
