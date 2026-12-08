-- SCD2 rule: versions of the same customer must not overlap in time.
-- If they did, one order could match two addresses and be double counted.
select a.customer_id, a.customer_sk as version_a, b.customer_sk as version_b
from {{ ref('dim_customer') }} a
join {{ ref('dim_customer') }} b
  on  a.customer_id = b.customer_id
  and a.customer_sk < b.customer_sk
  and a.valid_from  < b.valid_to
  and b.valid_from  < a.valid_to