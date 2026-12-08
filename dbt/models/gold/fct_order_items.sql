select
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    cast(date_format(o.order_purchase_timestamp, 'yyyyMMdd') as int) as order_date_key,
    o.order_status,
    i.price,
    i.freight_value,
    i.price + i.freight_value as item_total
from {{ source('silver', 'order_items') }} i
join {{ source('silver', 'orders') }} o
    using (order_id)