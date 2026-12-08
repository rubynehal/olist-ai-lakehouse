# Databricks notebook source
from datetime import datetime, timezone

ENDPOINT = "system.ai.meta-llama-3-3-70b-instruct"   # same model as day 5–6
WINDOW_HOURS = 24          # "recent" = last 24 hours
FORCE_TEST_ANOMALY = False # set True once to test the email path

run_ts = datetime.now(timezone.utc)
checks = []   # each item: (metric, value, rule, status, detail)

def one(sql):
    """Run SQL and return the first value of the first row."""
    return spark.sql(sql).first()[0]

def check(metric, value, is_anomaly, rule, detail=""):
    checks.append((metric,
                   None if value is None else float(value),
                   rule,
                   "ANOMALY" if is_anomaly else "OK",
                   detail))
FORCE_TEST_ANOMALY = False
print("Run started:", run_ts)

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS olist.ops")

spark.sql("""
CREATE TABLE IF NOT EXISTS olist.ops.data_health_log (
  run_ts    TIMESTAMP,
  metric    STRING,
  value     DOUBLE,
  rule      STRING,
  status    STRING,
  detail    STRING
)""")

spark.sql("""
CREATE TABLE IF NOT EXISTS olist.ops.data_health_summary (
  run_ts      TIMESTAMP,
  n_checks    INT,
  n_anomalies INT,
  anomalies   STRING,
  summary     STRING
)""")
print("Tables ready")

# COMMAND ----------

# 1. Freshness: how long since silver.orders last changed?
h = one("""
  SELECT (unix_timestamp(current_timestamp()) - unix_timestamp(max(_silver_updated_at))) / 3600
  FROM olist.silver.orders""")
check("hours_since_silver_orders_update", round(h, 1), h > 26, "> 26 hours = pipeline stale")

# 2. Volume: how many orders were added or changed in the window?
n = one(f"""
  SELECT count(*) FROM olist.silver.orders
  WHERE _silver_updated_at >= current_timestamp() - INTERVAL {WINDOW_HOURS} HOURS""")
check("orders_changed_last_24h", n, n == 0 or n > 5000,
      "0 = nothing arrived, > 5000 = unusual spike (normal run ≈ 300)")

# COMMAND ----------

# 3. Bronze vs silver: every order id in bronze should be in silver exactly once
diff_bs = one("""
  SELECT (SELECT count(DISTINCT order_id) FROM olist.bronze.orders)
       - (SELECT count(*)                 FROM olist.silver.orders)""")
check("bronze_minus_silver_orders", diff_bs, diff_bs != 0, "must be 0")

# 4. Silver vs gold: if this is not 0, dbt has not run after the last load
diff_sg = one("""
  SELECT (SELECT count(*) FROM olist.silver.orders)
       - (SELECT count(*) FROM olist.gold.fct_orders)""")
check("silver_minus_gold_orders", diff_sg, diff_sg != 0, "must be 0 (else gold is stale)")

# COMMAND ----------

# 5. LLM backlog: reviews with text that still have no enrichment
backlog = one("SELECT count_if(has_text AND NOT is_enriched) FROM olist.gold.fct_reviews")
check("reviews_not_enriched", backlog, backlog > 100,
      "> 100 = LLM job failing or not running (normal ≈ 10 stubborn reviews)")

# 6 + 7. Did customers suddenly get angrier, or complain more about late delivery?
#        recent   = enriched in the last WINDOW_HOURS
#        baseline = enriched BEFORE that window (so a bad batch can't hide in its own baseline)
#        1.0D / 0.0D = DOUBLE literals, so Python gets floats (not Decimal)
r = spark.sql(f"""
  SELECT
    count_if(enriched_at >= current_timestamp() - INTERVAL {WINDOW_HOURS} HOURS)                AS recent_n,
    avg(IF(sentiment = 'negative', 1.0D, 0.0D))
      FILTER (WHERE enriched_at >= current_timestamp() - INTERVAL {WINDOW_HOURS} HOURS)         AS recent_neg,
    avg(IF(sentiment = 'negative', 1.0D, 0.0D))
      FILTER (WHERE enriched_at <  current_timestamp() - INTERVAL {WINDOW_HOURS} HOURS)         AS base_neg,
    avg(IF(complaint_topic = 'late_delivery', 1.0D, 0.0D))
      FILTER (WHERE enriched_at >= current_timestamp() - INTERVAL {WINDOW_HOURS} HOURS)         AS recent_late,
    avg(IF(complaint_topic = 'late_delivery', 1.0D, 0.0D))
      FILTER (WHERE enriched_at <  current_timestamp() - INTERVAL {WINDOW_HOURS} HOURS)         AS base_late
  FROM olist.silver.reviews_enriched""").first()

enough  = r.recent_n >= 30   # too few recent reviews = no conclusion
ok_base = enough and r.base_neg is not None and r.recent_neg is not None

check("negative_review_share_recent",
      None if r.recent_neg is None else round(r.recent_neg * 100, 1),
      ok_base and r.recent_neg > r.base_neg + 0.15,
      "> baseline + 15 pts (needs ≥ 30 recent reviews and a baseline)",
      f"recent reviews: {r.recent_n}, baseline: {'n/a' if r.base_neg is None else round(r.base_neg*100, 1)}%")

check("late_delivery_complaint_share_recent",
      None if r.recent_late is None else round(r.recent_late * 100, 1),
      ok_base and r.recent_late > r.base_late + 0.10,
      "> baseline + 10 pts (needs ≥ 30 recent reviews and a baseline)",
      f"recent reviews: {r.recent_n}, baseline: {'n/a' if r.base_late is None else round(r.base_late*100, 1)}%")

# 8. Payment mismatches stored by the day 8 dbt test
pm = one("SELECT count(*) FROM olist.gold_dbt_test__audit.assert_payments_match_order_total")
check("payment_mismatch_orders", pm, pm > 500, "> 500 (normal ≈ 254, installment interest)")

if FORCE_TEST_ANOMALY:
    check("forced_test_anomaly", 1, True, "test only", "FORCE_TEST_ANOMALY=True")

# COMMAND ----------

from pyspark.sql import Row

log_df = spark.createDataFrame(
    [Row(run_ts=run_ts, metric=m, value=v, rule=t, status=s, detail=d) for m, v, t, s, d in checks],
    schema="run_ts timestamp, metric string, value double, rule string, status string, detail string")
log_df.write.mode("append").saveAsTable("olist.ops.data_health_log")

display(log_df)
anomalies = [c for c in checks if c[3] == "ANOMALY"]
print(f"{len(checks)} checks, {len(anomalies)} anomalies")

# COMMAND ----------

if not anomalies:
    summary = f"All {len(checks)} data health checks passed."
else:
    facts = "\n".join(f"- {m}: value={v}, rule: {t}, status={s}. {d}" for m, v, t, s, d in checks)
    prompt = f"""You are a data reliability engineer writing a short alert for a data team.
Below are today's health checks for an e-commerce lakehouse (orders, payments, and customer
reviews enriched by an LLM). Pipeline: Postgres -> ADF -> bronze -> silver -> LLM enrichment -> dbt gold.

Write at most 6 short lines of plain text, no markdown:
1) One line: how many checks failed out of how many.
2) One line per ANOMALY: what it means for the business and the most likely cause in this pipeline.
3) One line: the first thing the engineer should check.
Only use the numbers given. Do not invent numbers.

Checks:
{facts}"""
    summary = spark.sql(
        f"SELECT ai_query('{ENDPOINT}', :p) AS s", args={"p": prompt}
    ).first()["s"]

spark.createDataFrame(
    [Row(run_ts=run_ts, n_checks=len(checks), n_anomalies=len(anomalies),
         anomalies=", ".join(a[0] for a in anomalies), summary=summary)],
    schema="run_ts timestamp, n_checks int, n_anomalies int, anomalies string, summary string"
).write.mode("append").saveAsTable("olist.ops.data_health_summary")

print(summary)

# COMMAND ----------

