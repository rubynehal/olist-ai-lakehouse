with items as (
    select
        order_id,
        count(*)           as item_count,
        sum(price)         as items_value,
        sum(freight_value) as freight_value
    from {{ source('silver', 'order_items') }}
    group by order_id
),

payments as (
    select
        order_id,
        sum(payment_value)        as payment_value,
        count(*)                  as payment_count,
        max(payment_installments) as max_installments
    from {{ source('silver', 'order_payments') }}
    group by order_id
),

orders as (
    select * from {{ source('silver', 'orders') }}
)

select
    o.order_id,
    c.customer_sk,
    o.customer_id,
    cast(date_format(o.order_purchase_timestamp, 'yyyyMMdd') as int) as order_date_key,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    coalesce(i.item_count, 0)    as item_count,
    coalesce(i.items_value, 0)   as items_value,
    coalesce(i.freight_value, 0) as freight_value,
    coalesce(p.payment_value, 0) as payment_value,
    coalesce(p.payment_count, 0) as payment_count,
    p.max_installments,
    datediff(o.order_delivered_customer_date, o.order_purchase_timestamp) as delivery_days,
    case
        when o.order_delivered_customer_date is null then null
        when o.order_delivered_customer_date > o.order_estimated_delivery_date then true
        else false
    end as is_late
from orders o
left join items    i using (order_id)
left join payments p using (order_id)
left join {{ ref('dim_customer') }} c
    on  o.customer_id = c.customer_id
    and o.order_purchase_timestamp >= c.valid_from
    and o.order_purchase_timestamp <  c.valid_to