import os
import uuid
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()
engine = create_engine(
    f"postgresql+psycopg2://{os.environ['PG_USER']}:{os.environ['PG_PASSWORD']}"
    f"@{os.environ['PG_HOST']}:5432/{os.environ.get('PG_DB', 'olist')}?sslmode=require"
)
N_NEW, N_UPDATE = 200, 100

with engine.begin() as conn:
    # 1. New orders: copy random existing orders under new IDs
    sources = conn.execute(text(
        "SELECT order_id FROM legacy.orders ORDER BY random() LIMIT :n"),
        {"n": N_NEW}).scalars().all()

    for old_id in sources:
        p = {"new_id": uuid.uuid4().hex, "old_id": old_id}
        conn.execute(text("""
            INSERT INTO legacy.orders
              (order_id, customer_id, order_status, order_purchase_timestamp,
               order_estimated_delivery_date, updated_at)
            SELECT :new_id, customer_id, 'created', now(),
                   now() + interval '10 days', now()
            FROM legacy.orders WHERE order_id = :old_id"""), p)
        conn.execute(text("""
            INSERT INTO legacy.order_items
              (order_id, order_item_id, product_id, seller_id,
               shipping_limit_date, price, freight_value, updated_at)
            SELECT :new_id, order_item_id, product_id, seller_id,
                   now() + interval '3 days', price, freight_value, now()
            FROM legacy.order_items WHERE order_id = :old_id"""), p)
        conn.execute(text("""
            INSERT INTO legacy.order_payments
              (order_id, payment_sequential, payment_type,
               payment_installments, payment_value, updated_at)
            SELECT :new_id, payment_sequential, payment_type,
                   payment_installments, payment_value, now()
            FROM legacy.order_payments WHERE order_id = :old_id"""), p)

    # 2. Status updates: move open orders one step forward
    result = conn.execute(text("""
        UPDATE legacy.orders
        SET order_status = CASE order_status
                WHEN 'created'  THEN 'approved'
                WHEN 'approved' THEN 'shipped'
                ELSE 'delivered' END,
            order_approved_at = COALESCE(order_approved_at, now()),
            updated_at = now()
        WHERE order_id IN (
            SELECT order_id FROM legacy.orders
            WHERE order_status IN ('created', 'approved', 'shipped')
            ORDER BY random() LIMIT :n)"""), {"n": N_UPDATE})

print(f"Inserted {N_NEW} new orders, updated {result.rowcount} existing orders")