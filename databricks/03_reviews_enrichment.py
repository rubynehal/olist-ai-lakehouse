# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT ai_query('system.ai.meta-llama-3-3-70b-instruct',
# MAGIC                 'Translate to English: "O produto chegou atrasado e quebrado."') AS test;

# COMMAND ----------

import uuid, datetime

ENDPOINT = "system.ai.meta-llama-3-3-70b-instruct"
SAMPLE_SIZE = 500                          # today: sample only

TOPICS = ["late_delivery", "damaged_item", "wrong_item", "missing_item",
          "product_quality", "seller_communication", "refund_or_return",
          "other", "none"]

PROMPT = (
    "You analyse customer reviews from a Brazilian e-commerce website. "
    "The review is in Portuguese. "
    "You MUST always return ALL FOUR fields, never leave any out: "
    "review_en = a faithful English translation of the full review (never empty, "
    "even if the review is very short); "
    "sentiment = exactly one of: positive, neutral, negative; "
    "sentiment_score = a number from -1 (very negative) to 1 (very positive); "
    "complaint_topic = exactly one of: " + ", ".join(TOPICS) +
    " (use none if there is no complaint). "
    'Example: {"review_en": "Arrived late but works well.", "sentiment": "neutral", '
    '"sentiment_score": 0.1, "complaint_topic": "late_delivery"}. '
    "Review: "
)

RESPONSE_FORMAT = ("STRUCT<enrichment:STRUCT<review_en:STRING, sentiment:STRING, "
                   "sentiment_score:DOUBLE, complaint_topic:STRING>>")
print("Settings ready")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.silver.reviews_enriched (
# MAGIC   review_id STRING, order_id STRING, text_hash STRING,
# MAGIC   review_en STRING, sentiment STRING, sentiment_score DOUBLE, complaint_topic STRING,
# MAGIC   model STRING, run_id STRING, enriched_at TIMESTAMP);
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS olist.silver.reviews_quarantine (
# MAGIC   review_id STRING, order_id STRING, text_hash STRING,
# MAGIC   raw_response STRING, error STRING, run_id STRING, failed_at TIMESTAMP);
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS olist.silver.llm_run_log (
# MAGIC   run_id STRING, model STRING, rows_sent BIGINT, rows_ok BIGINT, rows_failed BIGINT,
# MAGIC   est_input_tokens BIGINT, started_at TIMESTAMP, finished_at TIMESTAMP);

# COMMAND ----------

run_id = str(uuid.uuid4())
started = datetime.datetime.utcnow()

to_enrich = spark.sql(f"""
WITH reviews AS (
  SELECT review_id, order_id,
         concat_ws(' | ', review_comment_title, review_comment_message) AS review_text
  FROM olist.silver.order_reviews
  WHERE review_comment_title IS NOT NULL OR review_comment_message IS NOT NULL
),
sample AS (
  SELECT *, sha2(review_text, 256) AS text_hash
  FROM reviews
  ORDER BY review_id, order_id
  LIMIT {SAMPLE_SIZE}
)
SELECT s.* FROM sample s
LEFT ANTI JOIN olist.silver.reviews_enriched e
  ON s.review_id = e.review_id AND s.order_id = e.order_id AND s.text_hash = e.text_hash
""")
to_enrich.createOrReplaceTempView("to_enrich")
print("Reviews to send to the LLM:", to_enrich.count())

# COMMAND ----------

raw = spark.sql(f"""
SELECT review_id, order_id, text_hash, length(review_text) AS input_chars,
       ai_query('{ENDPOINT}',
                concat(:prompt, review_text),
                responseFormat => '{RESPONSE_FORMAT}',
                failOnError => false) AS resp
FROM to_enrich
""", args={"prompt": PROMPT})

raw.write.mode("overwrite").saveAsTable("olist.silver._llm_staging")
print("LLM responses saved:", spark.table("olist.silver._llm_staging").count())

# COMMAND ----------

spark.sql(f"DELETE FROM olist.silver.reviews_quarantine WHERE run_id = '{run_id}'")
spark.sql(f"DELETE FROM olist.silver.llm_run_log WHERE run_id = '{run_id}'")
print("Cleared failed attempt for run", run_id)

# COMMAND ----------

topics_sql = ", ".join(f"'{t}'" for t in TOPICS)

flat_schema = ("review_en STRING, sentiment STRING, "
               "sentiment_score DOUBLE, complaint_topic STRING")
wrapped_schema = f"enrichment STRUCT<{flat_schema}>"

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW parsed AS
SELECT review_id, order_id, text_hash,
       coalesce(from_json(resp.result, '{wrapped_schema}').enrichment,
                from_json(resp.result, '{flat_schema}')) AS e,
       resp.result AS raw_response, resp.errorMessage AS error
FROM olist.silver._llm_staging
""")

# clean values once, so the rules and the MERGE use the same cleaned values
spark.sql("""
CREATE OR REPLACE TEMP VIEW cleaned AS
SELECT review_id, order_id, text_hash, raw_response, error,
       e.review_en                                            AS review_en,
       regexp_extract(lower(e.sentiment), '[a-z]+', 0)        AS sentiment,
       e.sentiment_score                                      AS sentiment_score,
       regexp_extract(lower(e.complaint_topic), '[a-z_]+', 0) AS complaint_topic
FROM parsed
""")

valid = f"""coalesce(
  error IS NULL AND review_en IS NOT NULL AND trim(review_en) <> ''
  AND sentiment IN ('positive','neutral','negative')
  AND sentiment_score BETWEEN -1 AND 1
  AND complaint_topic IN ({topics_sql}), false)"""

spark.sql(f"""
MERGE INTO olist.silver.reviews_enriched t
USING (
  SELECT review_id, order_id, text_hash, review_en, sentiment, sentiment_score,
         complaint_topic, '{ENDPOINT}' AS model, '{run_id}' AS run_id,
         current_timestamp() AS enriched_at
  FROM cleaned WHERE {valid}
) s
ON t.review_id = s.review_id AND t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
INSERT INTO olist.silver.reviews_quarantine
SELECT review_id, order_id, text_hash, raw_response,
       coalesce(error, 'failed validation'), '{run_id}', current_timestamp()
FROM cleaned WHERE NOT {valid}
""")
print("Validation done")

# COMMAND ----------

s = spark.sql("SELECT count(*) AS sent, coalesce(sum(input_chars),0) AS chars "
              "FROM olist.silver._llm_staging").first()
ok = spark.sql(f"SELECT count(*) AS c FROM olist.silver.reviews_enriched "
               f"WHERE run_id = '{run_id}'").first().c
failed = spark.sql(f"SELECT count(*) AS c FROM olist.silver.reviews_quarantine "
                   f"WHERE run_id = '{run_id}'").first().c
est_tokens = int((s.chars + len(PROMPT) * s.sent) / 4)   # ~4 characters per token

spark.sql(f"""
INSERT INTO olist.silver.llm_run_log VALUES
('{run_id}', '{ENDPOINT}', {s.sent}, {ok}, {failed}, {est_tokens},
 timestamp'{started:%Y-%m-%d %H:%M:%S}', current_timestamp())
""")
print(f"sent={s.sent}  ok={ok}  failed={failed}  est_input_tokens={est_tokens:,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT resp.errorMessage AS error, left(resp.result, 300) AS result_start
# MAGIC FROM olist.silver._llm_staging
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT e.sentiment, e.complaint_topic, e.sentiment_score,
# MAGIC        left(raw_response, 150) AS response_start, count(*) AS n
# MAGIC FROM parsed
# MAGIC WHERE NOT coalesce(
# MAGIC   error IS NULL AND e.review_en IS NOT NULL
# MAGIC   AND lower(e.sentiment) IN ('positive','neutral','negative')
# MAGIC   AND e.sentiment_score BETWEEN -1 AND 1
# MAGIC   AND lower(e.complaint_topic) IN ('late_delivery','damaged_item','wrong_item','missing_item',
# MAGIC        'product_quality','seller_communication','refund_or_return','other','none'), false)
# MAGIC GROUP BY ALL ORDER BY n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS still_failing
# MAGIC FROM olist.silver.reviews_quarantine q
# MAGIC LEFT ANTI JOIN olist.silver.reviews_enriched e USING (review_id, order_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS enriched FROM olist.silver.reviews_enriched;
# MAGIC SELECT * FROM olist.silver.llm_run_log ORDER BY started_at;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT r.review_comment_message, e.review_en, e.sentiment, e.sentiment_score, e.complaint_topic
# MAGIC FROM olist.silver.reviews_enriched e
# MAGIC JOIN olist.silver.order_reviews r USING (review_id, order_id)
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT sentiment, complaint_topic, count(*) AS reviews
# MAGIC FROM olist.silver.reviews_enriched
# MAGIC GROUP BY ALL ORDER BY reviews DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT round(100 * avg(CASE
# MAGIC          WHEN r.review_score <= 2 AND e.sentiment = 'negative' THEN 1
# MAGIC          WHEN r.review_score >= 4 AND e.sentiment = 'positive' THEN 1
# MAGIC          ELSE 0 END), 1) AS agreement_pct
# MAGIC FROM olist.silver.reviews_enriched e
# MAGIC JOIN olist.silver.order_reviews r USING (review_id, order_id)
# MAGIC WHERE r.review_score <> 3;

# COMMAND ----------

run_id = str(uuid.uuid4())
started = datetime.datetime.utcnow()

to_enrich = spark.sql(f"""
WITH reviews AS (
  SELECT review_id, order_id,
         concat_ws(' | ', review_comment_title, review_comment_message) AS review_text
  FROM olist.silver.order_reviews
  WHERE review_comment_title IS NOT NULL OR review_comment_message IS NOT NULL
),
sample AS (
  SELECT *, sha2(review_text, 256) AS text_hash
  FROM reviews
  ORDER BY review_id, order_id
  LIMIT {SAMPLE_SIZE}
)
SELECT s.* FROM sample s
LEFT ANTI JOIN olist.silver.reviews_enriched e
  ON s.review_id = e.review_id AND s.order_id = e.order_id AND s.text_hash = e.text_hash
""")
to_enrich.createOrReplaceTempView("to_enrich")
print("Reviews to send to the LLM:", to_enrich.count())

# COMMAND ----------

raw = spark.sql(f"""
SELECT review_id, order_id, text_hash, length(review_text) AS input_chars,
       ai_query('{ENDPOINT}',
                concat(:prompt, review_text),
                responseFormat => '{RESPONSE_FORMAT}',
                failOnError => false) AS resp
FROM to_enrich
""", args={"prompt": PROMPT})

raw.write.mode("overwrite").saveAsTable("olist.silver._llm_staging")
print("LLM responses saved:", spark.table("olist.silver._llm_staging").count())

# COMMAND ----------

topics_sql = ", ".join(f"'{t}'" for t in TOPICS)

flat_schema = ("review_en STRING, sentiment STRING, "
               "sentiment_score DOUBLE, complaint_topic STRING")
wrapped_schema = f"enrichment STRUCT<{flat_schema}>"

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW parsed AS
SELECT review_id, order_id, text_hash,
       coalesce(from_json(resp.result, '{wrapped_schema}').enrichment,
                from_json(resp.result, '{flat_schema}')) AS e,
       resp.result AS raw_response, resp.errorMessage AS error
FROM olist.silver._llm_staging
""")

# clean values once, so the rules and the MERGE use the same cleaned values
spark.sql("""
CREATE OR REPLACE TEMP VIEW cleaned AS
SELECT review_id, order_id, text_hash, raw_response, error,
       e.review_en                                            AS review_en,
       regexp_extract(lower(e.sentiment), '[a-z]+', 0)        AS sentiment,
       e.sentiment_score                                      AS sentiment_score,
       regexp_extract(lower(e.complaint_topic), '[a-z_]+', 0) AS complaint_topic
FROM parsed
""")

valid = f"""coalesce(
  error IS NULL AND review_en IS NOT NULL AND trim(review_en) <> ''
  AND sentiment IN ('positive','neutral','negative')
  AND sentiment_score BETWEEN -1 AND 1
  AND complaint_topic IN ({topics_sql}), false)"""

spark.sql(f"""
MERGE INTO olist.silver.reviews_enriched t
USING (
  SELECT review_id, order_id, text_hash, review_en, sentiment, sentiment_score,
         complaint_topic, '{ENDPOINT}' AS model, '{run_id}' AS run_id,
         current_timestamp() AS enriched_at
  FROM cleaned WHERE {valid}
) s
ON t.review_id = s.review_id AND t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
INSERT INTO olist.silver.reviews_quarantine
SELECT review_id, order_id, text_hash, raw_response,
       coalesce(error, 'failed validation'), '{run_id}', current_timestamp()
FROM cleaned WHERE NOT {valid}
""")
print("Validation done")

# COMMAND ----------

s = spark.sql("SELECT count(*) AS sent, coalesce(sum(input_chars),0) AS chars "
              "FROM olist.silver._llm_staging").first()
ok = spark.sql(f"SELECT count(*) AS c FROM olist.silver.reviews_enriched "
               f"WHERE run_id = '{run_id}'").first().c
failed = spark.sql(f"SELECT count(*) AS c FROM olist.silver.reviews_quarantine "
                   f"WHERE run_id = '{run_id}'").first().c
est_tokens = int((s.chars + len(PROMPT) * s.sent) / 4)   # ~4 characters per token

spark.sql(f"""
INSERT INTO olist.silver.llm_run_log VALUES
('{run_id}', '{ENDPOINT}', {s.sent}, {ok}, {failed}, {est_tokens},
 timestamp'{started:%Y-%m-%d %H:%M:%S}', current_timestamp())
""")
print(f"sent={s.sent}  ok={ok}  failed={failed}  est_input_tokens={est_tokens:,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_id, rows_sent, rows_ok, rows_failed, est_input_tokens, started_at
# MAGIC FROM olist.silver.llm_run_log
# MAGIC ORDER BY started_at;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS enriched FROM olist.silver.reviews_enriched;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM olist.bronze.order_reviews) AS bronze,
# MAGIC        (SELECT count(*) FROM olist.silver.order_reviews) AS silver;

# COMMAND ----------

