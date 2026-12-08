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
PROMPT_VERSION = "v2"

RESPONSE_FORMAT = ("STRUCT<enrichment:STRUCT<review_en:STRING, sentiment:STRING, "
                   "sentiment_score:DOUBLE, complaint_topic:STRING>>")
print("Settings ready")
BATCH_SIZE = 2000       # reviews per batch
MAX_BATCHES = 25        # 1 = test batch; set to 25 for the full run
import warnings; warnings.filterwarnings("ignore", category=DeprecationWarning)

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

# MAGIC %sql
# MAGIC SELECT
# MAGIC   count(*) AS reviews_with_text,
# MAGIC   (SELECT count(*) FROM olist.silver.reviews_enriched) AS already_done,
# MAGIC   count(*) - (SELECT count(*) FROM olist.silver.reviews_enriched) AS remaining
# MAGIC FROM olist.silver.order_reviews
# MAGIC WHERE review_comment_title IS NOT NULL OR review_comment_message IS NOT NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE olist.silver.review_label_sample AS
# MAGIC SELECT r.review_id, r.order_id, r.review_comment_title, r.review_comment_message
# MAGIC FROM olist.silver.reviews_enriched e
# MAGIC JOIN olist.silver.order_reviews r USING (review_id, order_id)
# MAGIC ORDER BY sha2(r.review_id, 256)
# MAGIC LIMIT 100;
# MAGIC
# MAGIC SELECT * FROM olist.silver.review_label_sample;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS rows,
# MAGIC        count(DISTINCT review_id, order_id) AS unique_keys,
# MAGIC        sum(CASE WHEN my_sentiment IS NULL OR my_topic IS NULL THEN 1 ELSE 0 END) AS missing_labels
# MAGIC FROM olist.silver.review_labels;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS labelled,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_sentiment)) = e.sentiment THEN 1 ELSE 0 END), 1) AS sentiment_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_topic)) = e.complaint_topic THEN 1 ELSE 0 END), 1) AS topic_accuracy_pct
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT l.review_comment_message, e.review_en,
# MAGIC        l.my_sentiment, e.sentiment AS model_sentiment,
# MAGIC        l.my_topic, e.complaint_topic AS model_topic
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id)
# MAGIC WHERE lower(trim(l.my_sentiment)) <> e.sentiment
# MAGIC    OR lower(trim(l.my_topic)) <> e.complaint_topic;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT lower(trim(l.my_topic)) AS my_topic, e.complaint_topic AS model_topic, count(*) AS n
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id)
# MAGIC WHERE lower(trim(l.my_topic)) <> e.complaint_topic
# MAGIC GROUP BY ALL ORDER BY n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT review_id, order_id, review_comment_title, review_comment_message,
# MAGIC        my_sentiment, my_topic
# MAGIC FROM olist.silver.review_labels
# MAGIC WHERE lower(trim(my_topic)) IN ('other', 'product_quality')
# MAGIC ORDER BY my_topic;

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE olist.silver.review_labels
# MAGIC SET my_topic = 'none'
# MAGIC WHERE review_id IN (
# MAGIC   '02dbc500e5fa9b77e5b1c42dfd77dcdd',
# MAGIC   '018ae439c29d6c6fc8e84ce03f2ec379',
# MAGIC   '01d18deda36176adb496702f794c7ac8',
# MAGIC   '00c154d3a079672aab23c0ab34032f00',
# MAGIC   '01be0a30ff6e06bfde5e1acc5c5f4a7d',
# MAGIC   '02da81c02b4e28478e9741ea0c26da21',
# MAGIC   '019b28ab27a98e902f93cff6243304f2',
# MAGIC   '01de9c30dac50492f75e5837a8d38dcc',
# MAGIC   '01718c967d01c51655c9782c5dfbfbf5',
# MAGIC   '01829381f3e8056495cf3c43122cbada',
# MAGIC   '0302ac24139f464e1306fa2a16baa454',
# MAGIC   '02f1ac2848069e79cff5433e9a149d55',
# MAGIC   '0280899f05e1401ad1545621ee8174af',
# MAGIC   '00f04f26216b6ef7ae52ba92d40a9dfe',
# MAGIC   '026725a76a65e38ebb117a2a4138dc09',
# MAGIC   '014814de24b3fa4f75ce23fd434b6461',
# MAGIC   '017ac0cced7726375a305bb2a8849f65',
# MAGIC   '00b385c367ca681c5800956f540f62b8',
# MAGIC   '005fc7abaa7a67d3ce8f49aee64e2751',
# MAGIC   '020ed8f7741bc693d6a40a71cc82a24e',
# MAGIC   '018278677675e07184d9a078560f836b',
# MAGIC   '0234abe22674d1798d6c3f95aea9033b'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT lower(trim(my_topic)) AS my_topic, count(*) AS n
# MAGIC FROM olist.silver.review_labels
# MAGIC GROUP BY ALL ORDER BY n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.silver.review_labels
# MAGIC ORDER BY review_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS labelled,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_sentiment)) = e.sentiment THEN 1 ELSE 0 END), 1) AS sentiment_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_topic)) = e.complaint_topic THEN 1 ELSE 0 END), 1) AS topic_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN (lower(trim(l.my_topic)) = 'none') = (e.complaint_topic = 'none') THEN 1 ELSE 0 END), 1) AS complaint_detection_pct
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT lower(trim(l.my_sentiment)) AS my_sentiment, e.sentiment AS model_sentiment, count(*) AS n
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id)
# MAGIC WHERE lower(trim(l.my_sentiment)) <> e.sentiment
# MAGIC GROUP BY ALL ORDER BY n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT lower(trim(l.my_topic)) AS my_topic, e.complaint_topic AS model_topic, count(*) AS n
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id)
# MAGIC WHERE lower(trim(l.my_topic)) <> e.complaint_topic
# MAGIC GROUP BY ALL ORDER BY n DESC;

# COMMAND ----------

print(PROMPT_VERSION)
print(PROMPT[:300])

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM olist.silver.reviews_enriched
# MAGIC WHERE review_id IN (SELECT review_id FROM olist.silver.review_labels);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS enriched FROM olist.silver.reviews_enriched;

# COMMAND ----------

run_id = str(uuid.uuid4())
started = datetime.datetime.utcnow()

to_enrich = spark.sql("""
WITH reviews AS (
  SELECT r.review_id, r.order_id,
         concat_ws(' | ', r.review_comment_title, r.review_comment_message) AS review_text
  FROM olist.silver.order_reviews r
  JOIN olist.silver.review_labels l
    ON r.review_id = l.review_id AND r.order_id = l.order_id
)
SELECT *, sha2(review_text, 256) AS text_hash FROM reviews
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
# MAGIC SELECT count(*) AS enriched FROM olist.silver.reviews_enriched;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS labelled,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_sentiment)) = e.sentiment THEN 1 ELSE 0 END), 1) AS sentiment_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_topic)) = e.complaint_topic THEN 1 ELSE 0 END), 1) AS topic_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN (lower(trim(l.my_topic)) = 'none') = (e.complaint_topic = 'none') THEN 1 ELSE 0 END), 1) AS complaint_detection_pct
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT lower(trim(l.my_topic)) AS my_topic, e.complaint_topic AS model_topic, count(*) AS n
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id)
# MAGIC WHERE lower(trim(l.my_topic)) <> e.complaint_topic
# MAGIC GROUP BY ALL ORDER BY n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT l.review_comment_title, l.review_comment_message, e.review_en,
# MAGIC        l.my_topic, e.complaint_topic AS model_topic, l.my_sentiment, e.sentiment
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id)
# MAGIC WHERE lower(trim(l.my_topic)) <> 'none' AND e.complaint_topic = 'none';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS labelled,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_sentiment)) = e.sentiment THEN 1 ELSE 0 END), 1) AS sentiment_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN lower(trim(l.my_topic)) = e.complaint_topic THEN 1 ELSE 0 END), 1) AS topic_accuracy_pct,
# MAGIC   round(100 * avg(CASE WHEN (lower(trim(l.my_topic)) = 'none') = (e.complaint_topic = 'none') THEN 1 ELSE 0 END), 1) AS complaint_detection_pct
# MAGIC FROM olist.silver.review_labels l
# MAGIC JOIN olist.silver.reviews_enriched e USING (review_id, order_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE olist.silver.reviews_enriched ADD COLUMN prompt_version STRING;
# MAGIC
# MAGIC UPDATE olist.silver.reviews_enriched
# MAGIC SET prompt_version = CASE
# MAGIC   WHEN review_id IN (SELECT review_id FROM olist.silver.review_labels) THEN 'v3'
# MAGIC   ELSE 'v2' END;

# COMMAND ----------

print(PROMPT_VERSION, BATCH_SIZE, MAX_BATCHES)

# COMMAND ----------

cols = [c.name for c in spark.table("olist.silver.reviews_enriched").schema]

if "prompt_version" not in cols:
    spark.sql("ALTER TABLE olist.silver.reviews_enriched ADD COLUMN prompt_version STRING")
    print("Added column prompt_version")
else:
    print("Column prompt_version already exists")

# Label existing rows: the 100 hand-labelled reviews were last enriched with v3, the rest with v2
spark.sql("""
UPDATE olist.silver.reviews_enriched
SET prompt_version = CASE
  WHEN review_id IN (SELECT review_id FROM olist.silver.review_labels) THEN 'v3'
  ELSE 'v2' END
WHERE prompt_version IS NULL
""")
print(spark.sql("""SELECT prompt_version, count(*) AS n
                   FROM olist.silver.reviews_enriched GROUP BY 1""").collect())

# COMMAND ----------

def run_batch(job_started):
    """Enrich up to BATCH_SIZE reviews that aren't enriched yet. Returns (sent, ok, failed)."""
    run_id = str(uuid.uuid4())
    started = datetime.datetime.utcnow()

    # 1. Pick reviews with text that aren't enriched yet,
    #    skipping any that already failed earlier in THIS job (no endless retries)
    to_enrich = spark.sql(f"""
    WITH reviews AS (
      SELECT review_id, order_id,review_creation_date,
             concat_ws(' | ', review_comment_title, review_comment_message) AS review_text
      FROM olist.silver.order_reviews
      WHERE review_comment_title IS NOT NULL OR review_comment_message IS NOT NULL
    ),
    hashed AS (SELECT *, sha2(review_text, 256) AS text_hash FROM reviews)
    SELECT h.* FROM hashed h
    LEFT ANTI JOIN olist.silver.reviews_enriched e
      ON h.review_id = e.review_id AND h.order_id = e.order_id AND h.text_hash = e.text_hash
    LEFT ANTI JOIN (SELECT review_id, order_id FROM olist.silver.reviews_quarantine
                    WHERE failed_at >= timestamp'{job_started:%Y-%m-%d %H:%M:%S}') q
      ON h.review_id = q.review_id AND h.order_id = q.order_id
    ORDER BY h.review_creation_date DESC, h.review_id
    LIMIT {BATCH_SIZE}
    """)
    to_enrich.createOrReplaceTempView("to_enrich")
    n = to_enrich.count()
    if n == 0:
        return 0, 0, 0

    # 2. Call the LLM ONCE and save raw answers immediately (never pay twice)
    (spark.sql(f"""
        SELECT review_id, order_id, text_hash, length(review_text) AS input_chars,
               ai_query('{ENDPOINT}', concat(:prompt, review_text),
                        responseFormat => '{RESPONSE_FORMAT}',
                        failOnError => false) AS resp
        FROM to_enrich""", args={"prompt": PROMPT})
     .write.mode("overwrite").saveAsTable("olist.silver._llm_staging"))

    # 3. Parse (accept wrapped or flat JSON), then clean values once
    flat = "review_en STRING, sentiment STRING, sentiment_score DOUBLE, complaint_topic STRING"
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW cleaned AS
    WITH parsed AS (
      SELECT review_id, order_id, text_hash,
             resp.result AS raw_response, resp.errorMessage AS error,
             coalesce(from_json(resp.result, 'enrichment STRUCT<{flat}>').enrichment,
                      from_json(resp.result, '{flat}')) AS e
      FROM olist.silver._llm_staging)
    SELECT review_id, order_id, text_hash, raw_response, error,
           e.review_en AS review_en,
           regexp_extract(lower(e.sentiment), '[a-z]+', 0)        AS sentiment,
           e.sentiment_score                                      AS sentiment_score,
           regexp_extract(lower(e.complaint_topic), '[a-z_]+', 0) AS complaint_topic
    FROM parsed""")

    # 4. The rulebook
    topics_sql = ", ".join(f"'{t}'" for t in TOPICS)
    valid = f"""coalesce(
      error IS NULL AND review_en IS NOT NULL AND trim(review_en) <> ''
      AND sentiment IN ('positive','neutral','negative')
      AND sentiment_score BETWEEN -1 AND 1
      AND complaint_topic IN ({topics_sql}), false)"""

    # 5. Good rows -> enriched (MERGE), bad rows -> quarantine
    spark.sql(f"""
    MERGE INTO olist.silver.reviews_enriched t
    USING (SELECT review_id, order_id, text_hash, review_en, sentiment, sentiment_score,
                  complaint_topic, '{ENDPOINT}' AS model, '{run_id}' AS run_id,
                  current_timestamp() AS enriched_at, '{PROMPT_VERSION}' AS prompt_version
           FROM cleaned WHERE {valid}) s
    ON t.review_id = s.review_id AND t.order_id = s.order_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *""")

    spark.sql(f"""
    INSERT INTO olist.silver.reviews_quarantine
    SELECT review_id, order_id, text_hash, raw_response,
           coalesce(error, 'failed validation'), '{run_id}', current_timestamp()
    FROM cleaned WHERE NOT {valid}""")

    # 6. Log this batch
    s = spark.sql("SELECT count(*) AS sent, coalesce(sum(input_chars),0) AS chars "
                  "FROM olist.silver._llm_staging").first()
    ok = spark.sql(f"SELECT count(*) AS c FROM olist.silver.reviews_enriched "
                   f"WHERE run_id = '{run_id}'").first().c
    failed = spark.sql(f"SELECT count(*) AS c FROM olist.silver.reviews_quarantine "
                       f"WHERE run_id = '{run_id}'").first().c
    est = int((s.chars + len(PROMPT) * s.sent) / 4)
    spark.sql(f"""INSERT INTO olist.silver.llm_run_log VALUES
      ('{run_id}', '{ENDPOINT}', {s.sent}, {ok}, {failed}, {est},
       timestamp'{started:%Y-%m-%d %H:%M:%S}', current_timestamp())""")
    return s.sent, ok, failed

print("run_batch defined")

# COMMAND ----------

job_started = datetime.datetime.utcnow()
total_sent = total_ok = total_failed = 0

for i in range(1, MAX_BATCHES + 1):
    t0 = datetime.datetime.utcnow()
    sent, ok, failed = run_batch(job_started)
    mins = (datetime.datetime.utcnow() - t0).total_seconds() / 60
    total_sent += sent; total_ok += ok; total_failed += failed
    print(f"Batch {i}: sent={sent} ok={ok} failed={failed} ({mins:.1f} min) | "
          f"totals: ok={total_ok:,} failed={total_failed:,}")
    if sent == 0:
        print("Nothing left to enrich. Done.")
        break

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT rows_sent, rows_ok, rows_failed, est_input_tokens, started_at, finished_at
# MAGIC FROM olist.silver.llm_run_log ORDER BY started_at DESC LIMIT 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT prompt_version, count(*) AS n FROM olist.silver.reviews_enriched GROUP BY 1;

# COMMAND ----------

print("Prompt version:", PROMPT_VERSION)
print("Model:         ", ENDPOINT)
print("Batch size:    ", BATCH_SIZE)
print("Max batches:   ", MAX_BATCHES)
print("Max reviews:   ", BATCH_SIZE * MAX_BATCHES)
print("Function ready:", callable(run_batch))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   count(*) AS reviews_with_text,
# MAGIC   (SELECT count(*) FROM olist.silver.reviews_enriched) AS already_done,
# MAGIC   count(*) - (SELECT count(*) FROM olist.silver.reviews_enriched) AS remaining
# MAGIC FROM olist.silver.order_reviews
# MAGIC WHERE review_comment_title IS NOT NULL OR review_comment_message IS NOT NULL;

# COMMAND ----------

job_started = datetime.datetime.utcnow()
total_sent = total_ok = total_failed = 0

for i in range(1, MAX_BATCHES + 1):
    t0 = datetime.datetime.utcnow()
    sent, ok, failed = run_batch(job_started)
    mins = (datetime.datetime.utcnow() - t0).total_seconds() / 60
    total_sent += sent; total_ok += ok; total_failed += failed
    print(f"Batch {i}: sent={sent} ok={ok} failed={failed} ({mins:.1f} min) | "
          f"totals: ok={total_ok:,} failed={total_failed:,}")
    if sent == 0:
        print("Nothing left to enrich. Done.")
        break

# COMMAND ----------

job_started = datetime.datetime.utcnow()
total_sent = total_ok = total_failed = 0

for i in range(1, MAX_BATCHES + 1):
    t0 = datetime.datetime.utcnow()
    sent, ok, failed = run_batch(job_started)
    mins = (datetime.datetime.utcnow() - t0).total_seconds() / 60
    total_sent += sent; total_ok += ok; total_failed += failed
    print(f"Batch {i}: sent={sent} ok={ok} failed={failed} ({mins:.1f} min) | "
          f"totals: ok={total_ok:,} failed={total_failed:,}")
    if sent == 0:
        print("Nothing left to enrich. Done.")
        break

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH t AS (
# MAGIC   SELECT count(*) AS with_text FROM olist.silver.order_reviews
# MAGIC   WHERE review_comment_title IS NOT NULL OR review_comment_message IS NOT NULL)
# MAGIC SELECT t.with_text,
# MAGIC        (SELECT count(*) FROM olist.silver.reviews_enriched) AS enriched,
# MAGIC        (SELECT count(*) FROM olist.silver.reviews_quarantine q
# MAGIC         LEFT ANTI JOIN olist.silver.reviews_enriched e USING (review_id, order_id)) AS still_failing,
# MAGIC        round(100.0 * (SELECT count(*) FROM olist.silver.reviews_enriched) / t.with_text, 2) AS coverage_pct
# MAGIC FROM t;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT round(100 * avg(CASE
# MAGIC          WHEN r.review_score <= 2 AND e.sentiment = 'negative' THEN 1
# MAGIC          WHEN r.review_score >= 4 AND e.sentiment = 'positive' THEN 1
# MAGIC          ELSE 0 END), 1) AS agreement_pct, count(*) AS reviews
# MAGIC FROM olist.silver.reviews_enriched e
# MAGIC JOIN olist.silver.order_reviews r USING (review_id, order_id)
# MAGIC WHERE r.review_score <> 3;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT complaint_topic, count(*) AS reviews,
# MAGIC        round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct
# MAGIC FROM olist.silver.reviews_enriched
# MAGIC GROUP BY complaint_topic ORDER BY reviews DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS batches, sum(rows_sent) AS sent, sum(rows_ok) AS ok,
# MAGIC        sum(rows_failed) AS failed, sum(est_input_tokens) AS est_input_tokens,
# MAGIC        min(started_at) AS started, max(finished_at) AS finished
# MAGIC FROM olist.silver.llm_run_log
# MAGIC WHERE started_at >= '2026-12-08';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT prompt_version, count(*) AS n FROM olist.silver.reviews_enriched GROUP BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT r.review_comment_message, e.review_en, e.sentiment, e.complaint_topic
# MAGIC FROM olist.silver.reviews_enriched e
# MAGIC JOIN olist.silver.order_reviews r USING (review_id, order_id)
# MAGIC ORDER BY e.enriched_at DESC LIMIT 5;

# COMMAND ----------

