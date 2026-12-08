{% snapshot customers_snapshot %}

{{
  config(
    target_schema='gold',
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at'
  )
}}

select
  customer_id,
  customer_unique_id,
  customer_zip_code_prefix,
  customer_city,
  customer_state,
  updated_at
from {{ source('silver', 'customers') }}

{% endsnapshot %}