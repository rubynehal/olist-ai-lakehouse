import os
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()
engine = create_engine(
    f"postgresql+psycopg2://{os.environ['PG_USER']}:{os.environ['PG_PASSWORD']}"
    f"@{os.environ['PG_HOST']}:5432/{os.environ.get('PG_DB', 'olist')}?sslmode=require"
)

files = {
    "customers": ("olist_customers_dataset.csv", []),
    "sellers": ("olist_sellers_dataset.csv", []),
    "products": ("olist_products_dataset.csv", []),
    "category_translation": ("product_category_name_translation.csv", []),
    "orders": ("olist_orders_dataset.csv", [
        "order_purchase_timestamp", "order_approved_at",
        "order_delivered_carrier_date", "order_delivered_customer_date",
        "order_estimated_delivery_date"]),
    "order_items": ("olist_order_items_dataset.csv", ["shipping_limit_date"]),
    "order_payments": ("olist_order_payments_dataset.csv", []),
    "order_reviews": ("olist_order_reviews_dataset.csv", [
        "review_creation_date", "review_answer_timestamp"]),
}

with engine.begin() as conn:
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS legacy"))

for table, (csv, dates) in files.items():
    df = pd.read_csv(f"data/raw/{csv}", parse_dates=dates)
    df.to_sql(table, engine, schema="legacy", if_exists="replace",
              index=False, chunksize=5000, method="multi")
    print(f"{table:22s} {len(df):>10,} rows")

with engine.begin() as conn:
    for table in files:
        conn.execute(text(f"""
            ALTER TABLE legacy.{table}
            ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT now()"""))
    conn.execute(text(
        "UPDATE legacy.orders SET updated_at = order_purchase_timestamp"))
    conn.execute(text("""
        ALTER TABLE legacy.customers ADD PRIMARY KEY (customer_id);
        ALTER TABLE legacy.orders    ADD PRIMARY KEY (order_id);
        ALTER TABLE legacy.products  ADD PRIMARY KEY (product_id);
        ALTER TABLE legacy.sellers   ADD PRIMARY KEY (seller_id);
        CREATE INDEX IF NOT EXISTS idx_orders_updated ON legacy.orders (updated_at);
    """))
print("Load complete")