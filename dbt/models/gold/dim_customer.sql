with snap as (
    select * from {{ ref('customers_snapshot') }}
),

versioned as (
    select
        snap.*,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_no
    from snap
)

select
    dbt_scd_id                                    as customer_sk,
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    version_no,
    case when version_no = 1 then timestamp'1900-01-01'
         else dbt_valid_from end                  as valid_from,
    coalesce(dbt_valid_to, timestamp'9999-12-31') as valid_to,
    dbt_valid_to is null                          as is_current
from versioned