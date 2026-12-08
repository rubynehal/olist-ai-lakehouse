-- Business rule: what the customer paid should equal items + freight.
-- Differences above 1 BRL are flagged. Some are expected in Olist
-- (installment interest, vouchers), so this warns first and only errors
-- if the number of mismatches becomes unusually large.
{{ config(
    severity = 'error',
    warn_if  = '>0',
    error_if = '>1000',
    store_failures = true
) }}

with items as (
    select order_id, sum(price + freight_value) as items_total
    from {{ ref('fct_order_items') }}
    group by order_id
),
payments as (
    select order_id, sum(payment_value) as paid_total
    from {{ source('silver', 'order_payments') }}
    group by order_id
)
select
    i.order_id,
    i.items_total,
    p.paid_total,
    round(p.paid_total - i.items_total, 2) as diff
from items i
join payments p using (order_id)
where abs(p.paid_total - i.items_total) > 1.00