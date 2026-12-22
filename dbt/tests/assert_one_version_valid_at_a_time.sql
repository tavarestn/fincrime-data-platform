-- Fails if a customer has two snapshot versions that are valid at the same moment.
select a.customer_id
from {{ ref('customers_snapshot') }} a
join {{ ref('customers_snapshot') }} b
  on a.customer_id = b.customer_id
 and a.dbt_scd_id <> b.dbt_scd_id
 and a.dbt_valid_from < coalesce(b.dbt_valid_to, timestamp '9999-12-31')
 and b.dbt_valid_from < coalesce(a.dbt_valid_to, timestamp '9999-12-31')
