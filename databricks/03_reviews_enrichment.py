# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Reviews enrichment (production)
# MAGIC Enriches **new** reviews with an LLM (`ai_query`): English translation, sentiment,
# MAGIC sentiment score and complaint topic. Safe to re-run: reviews already enriched
# MAGIC (same id + same text hash) are skipped, invalid answers go to quarantine.
# MAGIC
# MAGIC Experiments, evaluation against hand labels and one-time migrations live in
# MAGIC `03_reviews_enrichment_dev`.

# COMMAND ----------

# Cell 1: settings
import uuid, datetime
import warnings; warnings.filterwarnings("ignore", category=DeprecationWarning)

ENDPOINT = "system.ai.meta-llama-3-3-70b-instruct"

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

BATCH_SIZE = 2000       # reviews per batch
MAX_BATCHES = 25        # safety cap: at most 50,000 reviews per run

print(f"Model {ENDPOINT} | prompt {PROMPT_VERSION} | batch {BATCH_SIZE} x {MAX_BATCHES}")

# COMMAND ----------

# Cell 2: tables (no-op if they already exist)
spark.sql("""
CREATE TABLE IF NOT EXISTS olist.silver.reviews_enriched (
  review_id STRING, order_id STRING, text_hash STRING,
  review_en STRING, sentiment STRING, sentiment_score DOUBLE, complaint_topic STRING,
  model STRING, run_id STRING, enriched_at TIMESTAMP, prompt_version STRING)""")

spark.sql("""
CREATE TABLE IF NOT EXISTS olist.silver.reviews_quarantine (
  review_id STRING, order_id STRING, text_hash STRING,
  raw_response STRING, error STRING, run_id STRING, failed_at TIMESTAMP)""")

spark.sql("""
CREATE TABLE IF NOT EXISTS olist.silver.llm_run_log (
  run_id STRING, model STRING, rows_sent BIGINT, rows_ok BIGINT, rows_failed BIGINT,
  est_input_tokens BIGINT, started_at TIMESTAMP, finished_at TIMESTAMP)""")

print("Tables ready")

# COMMAND ----------

# Cell 3: one batch
def run_batch(job_started):
    """Enrich up to BATCH_SIZE reviews that aren't enriched yet. Returns (sent, ok, failed)."""
    run_id = str(uuid.uuid4())
    started = datetime.datetime.utcnow()

    # 1. Pick reviews with text that aren't enriched yet,
    #    skipping any that already failed earlier in THIS job (no endless retries)
    to_enrich = spark.sql(f"""
    WITH reviews AS (
      SELECT review_id, order_id, review_creation_date,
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

# Cell 4: run batches until nothing is left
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

# Fail the job task loudly if the LLM is clearly broken (e.g. endpoint down),
# instead of reporting success with everything in quarantine.
# Small runs (like the ~10 reviews that always fail) are ignored.
if total_sent >= 50 and total_ok < 0.5 * total_sent:
    raise Exception(f"LLM enrichment unhealthy: only {total_ok} of {total_sent} reviews succeeded")

print(f"Run finished: sent={total_sent:,} ok={total_ok:,} failed={total_failed:,}")