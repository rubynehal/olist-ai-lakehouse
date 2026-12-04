# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

storage = "stolistlakenj28244"
checkpoints = f"abfss://lakehouse@{storage}.dfs.core.windows.net/_checkpoints/silver"

# COMMAND ----------

def blank_to_null(col_name):
    c = F.trim(F.col(col_name))
    return F.when(c == "", None).otherwise(c)

def clean_location(df, prefix):
    return (df
        .withColumn(f"{prefix}_zip_code_prefix",
                    F.lpad(F.col(f"{prefix}_zip_code_prefix").cast("string"), 5, "0"))
        .withColumn(f"{prefix}_city",  F.initcap(F.trim(F.col(f"{prefix}_city"))))
        .withColumn(f"{prefix}_state", F.upper(F.trim(F.col(f"{prefix}_state")))))

def t_customers(df): return clean_location(df, "customer")
def t_sellers(df):   return clean_location(df, "seller")

def t_products(df):
    return (df
        .withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length")
        .withColumn("product_category_name", blank_to_null("product_category_name")))

def t_category_translation(df):
    return (df
        .withColumn("product_category_name", F.trim("product_category_name"))
        .withColumn("product_category_name_english", F.trim("product_category_name_english")))

def t_orders(df):
    return df.withColumn("order_status", F.lower(F.trim("order_status")))

def t_order_items(df):
    return (df
        .withColumn("price", F.col("price").cast("decimal(10,2)"))
        .withColumn("freight_value", F.col("freight_value").cast("decimal(10,2)")))

def t_order_payments(df):
    return (df
        .withColumn("payment_type", F.lower(F.trim("payment_type")))
        .withColumn("payment_value", F.col("payment_value").cast("decimal(10,2)")))

def t_order_reviews(df):
    return (df
        .withColumn("review_score", F.col("review_score").cast("int"))
        .withColumn("review_comment_title", blank_to_null("review_comment_title"))
        .withColumn("review_comment_message", blank_to_null("review_comment_message")))

config = {
    "orders":               (["order_id"],                       t_orders),
    "customers":            (["customer_id"],                    t_customers),
    "products":             (["product_id"],                     t_products),
    "sellers":              (["seller_id"],                      t_sellers),
    "category_translation": (["product_category_name"],          t_category_translation),
    "order_items":          (["order_id", "order_item_id"],      t_order_items),
    "order_payments":       (["order_id", "payment_sequential"], t_order_payments),
    "order_reviews":        (["review_id", "order_id"],          t_order_reviews),
}

# COMMAND ----------

def upsert_batch(batch_df, batch_id, table, keys, transform):
    spark_ = batch_df.sparkSession
    target = f"olist.silver.{table}"

    # 1. clean, 2. drop rows with null keys, 3. keep the latest version per key in this batch
    w = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(),
                                          F.col("_ingested_at").desc())
    latest = (transform(batch_df)
        .filter(" AND ".join(f"{k} IS NOT NULL" for k in keys))
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn", "_rescued_data")
        .withColumn("_silver_updated_at", F.current_timestamp()))

    # 4. first run: create the table; later runs: MERGE
    if not spark_.catalog.tableExists(target):
        latest.write.saveAsTable(target)
        return

    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark_, target).alias("t")
        .merge(latest.alias("s"), condition)
        .whenMatchedUpdateAll(condition="s.updated_at >= t.updated_at")
        .whenNotMatchedInsertAll()
        .execute())

# COMMAND ----------

def load_silver(table):
    keys, transform = config[table]
    query = (spark.readStream.table(f"olist.bronze.{table}")
        .writeStream
        .foreachBatch(lambda df, bid: upsert_batch(df, bid, table, keys, transform))
        .option("checkpointLocation", f"{checkpoints}/{table}")
        .trigger(availableNow=True)
        .start())
    query.awaitTermination()
    return spark.table(f"olist.silver.{table}").count()

for t in config:
    rows = load_silver(t)
    print(f"{t:22s} {rows:>10,} rows in olist.silver.{t}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'orders' AS tbl, count(*) AS rows, count(DISTINCT order_id) AS distinct_keys
# MAGIC FROM olist.silver.orders
# MAGIC UNION ALL
# MAGIC SELECT 'order_items', count(*), count(DISTINCT order_id, order_item_id) FROM olist.silver.order_items
# MAGIC UNION ALL
# MAGIC SELECT 'order_payments', count(*), count(DISTINCT order_id, payment_sequential) FROM olist.silver.order_payments
# MAGIC UNION ALL
# MAGIC SELECT 'order_reviews', count(*), count(DISTINCT review_id, order_id) FROM olist.silver.order_reviews;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- leading zeros restored (should show 5-character codes like 01310)
# MAGIC SELECT customer_zip_code_prefix, customer_city, customer_state
# MAGIC FROM olist.silver.customers
# MAGIC WHERE customer_zip_code_prefix LIKE '0%' LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- column renamed and money typed correctly
# MAGIC DESCRIBE olist.silver.products;
# MAGIC DESCRIBE olist.silver.order_items;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id FROM olist.bronze.orders
# MAGIC GROUP BY order_id HAVING count(*) > 1 LIMIT 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze' AS layer, order_id, order_status, updated_at FROM olist.bronze.orders  WHERE order_id = '28b710ee679c498099b411e2288a8b33'
# MAGIC UNION ALL
# MAGIC SELECT 'silver',          order_id, order_status, updated_at FROM olist.silver.orders WHERE order_id = '28b710ee679c498099b411e2288a8b33'
# MAGIC ORDER BY updated_at;

# COMMAND ----------

def load_silver(table):
    keys, transform = config[table]
    query = (spark.readStream.table(f"olist.bronze.{table}")
        .writeStream
        .foreachBatch(lambda df, bid: upsert_batch(df, bid, table, keys, transform))
        .option("checkpointLocation", f"{checkpoints}/{table}")
        .trigger(availableNow=True)
        .start())
    query.awaitTermination()
    return spark.table(f"olist.silver.{table}").count()

for t in config:
    rows = load_silver(t)
    print(f"{t:22s} {rows:>10,} rows in olist.silver.{t}")

# COMMAND ----------

def load_silver(table):
    keys, transform = config[table]
    query = (spark.readStream.table(f"olist.bronze.{table}")
        .writeStream
        .foreachBatch(lambda df, bid: upsert_batch(df, bid, table, keys, transform))
        .option("checkpointLocation", f"{checkpoints}/{table}")
        .trigger(availableNow=True)
        .start())
    query.awaitTermination()
    return spark.table(f"olist.silver.{table}").count()

for t in config:
    rows = load_silver(t)
    print(f"{t:22s} {rows:>10,} rows in olist.silver.{t}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'orders' AS tbl, count(*) AS rows, count(DISTINCT order_id) AS distinct_keys
# MAGIC FROM olist.silver.orders
# MAGIC UNION ALL
# MAGIC SELECT 'order_items', count(*), count(DISTINCT order_id, order_item_id) FROM olist.silver.order_items
# MAGIC UNION ALL
# MAGIC SELECT 'order_payments', count(*), count(DISTINCT order_id, payment_sequential) FROM olist.silver.order_payments
# MAGIC UNION ALL
# MAGIC SELECT 'order_reviews', count(*), count(DISTINCT review_id, order_id) FROM olist.silver.order_reviews
# MAGIC UNION ALL
# MAGIC SELECT 'customers', count(*), count(DISTINCT customer_id) FROM olist.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_zip_code_prefix, customer_city, customer_state
# MAGIC FROM olist.silver.customers
# MAGIC WHERE customer_zip_code_prefix LIKE '0%' LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE olist.silver.products;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE olist.silver.order_items;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, count(*) AS versions
# MAGIC FROM olist.bronze.orders
# MAGIC GROUP BY order_id HAVING count(*) > 1
# MAGIC LIMIT 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze' AS layer, order_id, order_status, updated_at, _source_file
# MAGIC FROM olist.bronze.orders WHERE order_id = '28b710ee679c498099b411e2288a8b33'
# MAGIC UNION ALL
# MAGIC SELECT 'silver', order_id, order_status, updated_at, _source_file
# MAGIC FROM olist.silver.orders WHERE order_id = '28b710ee679c498099b411e2288a8b33'
# MAGIC ORDER BY layer, updated_at;

# COMMAND ----------

def load_silver(table):
    keys, transform = config[table]
    query = (spark.readStream.table(f"olist.bronze.{table}")
        .writeStream
        .foreachBatch(lambda df, bid: upsert_batch(df, bid, table, keys, transform))
        .option("checkpointLocation", f"{checkpoints}/{table}")
        .trigger(availableNow=True)
        .start())
    query.awaitTermination()
    return spark.table(f"olist.silver.{table}").count()

for t in config:
    rows = load_silver(t)
    print(f"{t:22s} {rows:>10,} rows in olist.silver.{t}")

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG ON CATALOG olist TO `account users`;
# MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA olist.silver TO `account users`;
# MAGIC SHOW GRANTS ON SCHEMA olist.silver;

# COMMAND ----------

