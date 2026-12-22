{{ config(materialized='table') }}

-- One row per business date: volumes, data quality signals and alerts.
with tx as (
    select
        delivered_ds                                              as ds,
        count(*)                                                  as transactions,
        count(distinct customer_id)                               as active_customers,
        round(sum(amount_brl), 2)                                 as volume_brl,
        round(avg(case when is_late then 1 else 0 end), 4)        as late_share,
        round(avg(case when counterparty_country is null then 1 else 0 end), 4) as missing_country_share
    from {{ ref('fct_transactions') }}
    group by delivered_ds
),

al as (
    select alert_date as ds, count(*) as alerts
    from {{ ref('mart_alerts') }}
    group by alert_date
)

select tx.*, coalesce(al.alerts, 0) as alerts
from tx
left join al using (ds)
order by ds
