# Databricks notebook source
storage = "stolistlakenj28244"
landing = f"abfss://bronze@{storage}.dfs.core.windows.net"
checkpoints = f"abfss://lakehouse@{storage}.dfs.core.windows.net/_checkpoints/bronze"

tables = ["orders", "order_items", "order_payments", "order_reviews",
          "customers", "products", "sellers", "category_translation"]

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col

def load_bronze(table):
    query = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaLocation", f"{checkpoints}/{table}/schema")
            .load(f"{landing}/{table}/")
            .withColumn("_ingested_at", current_timestamp())
            .withColumn("_source_file", col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", f"{checkpoints}/{table}/checkpoint")
            .option("mergeSchema", "true")
            .trigger(availableNow=True)
            .toTable(f"olist.bronze.{table}")
    )
    query.awaitTermination()
    return spark.table(f"olist.bronze.{table}").count()

# COMMAND ----------

for t in tables:
    rows = load_bronze(t)
    print(f"{t:22s} {rows:>10,} rows in olist.bronze.{t}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, updated_at, load_date, _ingested_at, _source_file
# MAGIC FROM olist.bronze.orders
# MAGIC ORDER BY updated_at DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, count(*) AS versions
# MAGIC FROM olist.bronze.orders
# MAGIC GROUP BY order_id
# MAGIC HAVING count(*) > 1
# MAGIC ORDER BY versions DESC
# MAGIC LIMIT 10;

# COMMAND ----------

for t in tables:
    rows = load_bronze(t)
    print(f"{t:22s} {rows:>10,} rows in olist.bronze.{t}")

# COMMAND ----------

for t in tables:
    rows = load_bronze(t)
    print(f"{t:22s} {rows:>10,} rows in olist.bronze.{t}")

# COMMAND ----------

