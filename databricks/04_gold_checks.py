# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT count(*) AS rows,
# MAGIC        count(DISTINCT customer_id) AS customers,
# MAGIC        sum(CASE WHEN dbt_valid_to IS NULL THEN 1 ELSE 0 END) AS current_versions
# MAGIC FROM olist.gold.customers_snapshot;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, customer_city, dbt_scd_id, dbt_valid_from, dbt_valid_to
# MAGIC FROM olist.gold.customers_snapshot LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'dim_customer' AS model, count(*) AS n FROM olist.gold.dim_customer
# MAGIC UNION ALL SELECT 'dim_product',     count(*) FROM olist.gold.dim_product
# MAGIC UNION ALL SELECT 'dim_seller',      count(*) FROM olist.gold.dim_seller
# MAGIC UNION ALL SELECT 'dim_date',        count(*) FROM olist.gold.dim_date
# MAGIC UNION ALL SELECT 'fct_orders',      count(*) FROM olist.gold.fct_orders
# MAGIC UNION ALL SELECT 'fct_order_items', count(*) FROM olist.gold.fct_order_items
# MAGIC UNION ALL SELECT 'fct_reviews',     count(*) FROM olist.gold.fct_reviews;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS orders_without_customer FROM olist.gold.fct_orders WHERE customer_sk IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT d.year_month,
# MAGIC        count(*)                                                AS orders,
# MAGIC        round(sum(f.payment_value), 0)                          AS revenue,
# MAGIC        round(100 * avg(CASE WHEN f.is_late THEN 1 ELSE 0 END), 1) AS late_pct
# MAGIC FROM olist.gold.fct_orders f
# MAGIC JOIN olist.gold.dim_date d ON f.order_date_key = d.date_key
# MAGIC WHERE d.year BETWEEN 2017 AND 2018
# MAGIC GROUP BY d.year_month
# MAGIC ORDER BY d.year_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, customer_city, customer_state, version_no, valid_from, valid_to, is_current
# MAGIC FROM olist.gold.dim_customer
# MAGIC WHERE customer_id IN ('00012a2ce6f8dcda20d059ce98491703',
# MAGIC                       '000161a058600d5901f007fab4c27140',
# MAGIC                       '0001fd6190edaaf884bcaf3d49edf079')
# MAGIC ORDER BY customer_id, version_no;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT f.order_id, f.order_purchase_timestamp, c.customer_city, c.customer_state, c.version_no
# MAGIC FROM olist.gold.fct_orders f
# MAGIC JOIN olist.gold.dim_customer c ON f.customer_sk = c.customer_sk
# MAGIC WHERE f.customer_id IN ('00012a2ce6f8dcda20d059ce98491703',
# MAGIC                         '000161a058600d5901f007fab4c27140',
# MAGIC                         '0001fd6190edaaf884bcaf3d49edf079');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM olist.gold.dim_customer)                     AS dim_customer_rows,
# MAGIC        (SELECT count(*) FROM olist.gold.dim_customer WHERE is_current)    AS current_customers,
# MAGIC        (SELECT count(*) FROM olist.gold.fct_orders)                       AS orders,
# MAGIC        (SELECT count(*) FROM olist.gold.fct_orders WHERE customer_sk IS NULL) AS orphan_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, column_name
# MAGIC FROM olist.information_schema.columns
# MAGIC WHERE table_schema = 'gold'
# MAGIC ORDER BY table_name, ordinal_position;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*)            AS mismatched_orders,
# MAGIC        round(avg(diff), 2) AS avg_diff,
# MAGIC        count_if(diff > 0)  AS paid_more,
# MAGIC        count_if(diff < 0)  AS paid_less
# MAGIC FROM olist.gold_dbt_test__audit.assert_payments_match_order_total;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_schema, table_name
# MAGIC FROM olist.information_schema.tables
# MAGIC WHERE table_name LIKE '%payments%';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.gold_dbt_test__audit.assert_payments_match_order_total
# MAGIC ORDER BY abs(diff) DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT o.max_installments > 1 AS used_installments, count(*) AS orders
# MAGIC FROM olist.gold_dbt_test__audit.assert_payments_match_order_total f
# MAGIC JOIN olist.gold.fct_orders o USING (order_id)
# MAGIC WHERE f.diff > 0
# MAGIC GROUP BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM olist.gold.fct_reviews WHERE complaint_topic = 'late_delivery';

# COMMAND ----------

