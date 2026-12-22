{{ config(materialized='table') }}

-- Explainable AML alerts. Each row says which rule fired, on whom, and the evidence.
with structuring as (
    select
        'STRUCTURING'                         as rule,
        customer_id,
        txn_date                              as alert_date,
        count(*)                              as txn_count,
        round(sum(amount_brl), 2)             as total_brl,
        max(customer_risk_at_txn)             as customer_risk,
        count(*) || ' deposits between R$9,000 and R$9,999.99 on the same day' as evidence
    from {{ ref('fct_transactions') }}
    where txn_type = 'deposit'
      and amount_brl between 9000 and 9999.99
    group by customer_id, txn_date
    having count(*) >= 3
),

high_risk_corridor as (
    select
        'HIGH_RISK_CORRIDOR'                  as rule,
        t.customer_id,
        t.txn_date                            as alert_date,
        count(*)                              as txn_count,
        round(sum(t.amount_brl), 2)           as total_brl,
        max(t.customer_risk_at_txn)           as customer_risk,
        'Transfer of R$' || round(sum(t.amount_brl), 2) || ' to ' || string_agg(distinct t.counterparty_country, ', ') as evidence
    from {{ ref('fct_transactions') }} t
    join {{ ref('high_risk_countries') }} h on h.country_code = t.counterparty_country
    where t.txn_type = 'transfer_out'
      and t.amount_brl >= 5000
    group by t.customer_id, t.txn_date
)

select
    md5(rule || customer_id || cast(alert_date as varchar)) as alert_id,
    *
from (
    select * from structuring
    union all
    select * from high_risk_corridor
)
