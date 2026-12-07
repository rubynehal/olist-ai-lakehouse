# Olist AI-Enriched Lakehouse (Azure)

Migrating a legacy PostgreSQL source to an Azure lakehouse
(ADF → ADLS Gen2 → Databricks → dbt → Power BI), with LLM enrichment.

## Progress
- Day 1: Azure resources, Neon Postgres source, Olist loaded, change simulator
- Day 2: ADF metadata-driven incremental pipeline (watermarks) → ADLS bronze Parquet; pipeline JSON in /adf
- Day 3: Failure test + email alerts; Unity Catalog setup; Auto Loader bronze Delta tables
- Day 4: Silver layer — cleaning, dedup, incremental MERGE, reconciliation with source
- Day 5: LLM review enrichment (500-review sample) — structured output, validation,
  quarantine, cache and run log; simulator now adds reviews

## Source data (initial load)
| Table | Rows |
|---|---|
| orders | 99,441 |
| customers | 99,441 |
| order_items | 112,650 |
| order_payments | 103,886 |
| order_reviews | 99,224 |
| products | 32,951 |
| sellers | 3,095 |
| category_translation | 71 |

Change simulator: each run inserts 200 new orders (with items and payments)
and advances ~100 order statuses, updating `updated_at` for incremental loads.

## Design notes
- Azure resources in Central India (single region, no transfer costs)
- ADLS Gen2 = storage account with hierarchical namespace enabled
- Databricks: Premium + Serverless workspace (Unity Catalog, Genie, AI functions)
- Source on Neon serverless Postgres: Azure free-trial subscriptions were blocked
  from creating PostgreSQL servers in every region tested (SKU and region
  restrictions), so the legacy source is hosted outside Azure; ADF ingests over SSL
- Geolocation table skipped (1M rows, not needed for the analysis, keeps the
  free Neon tier within its storage limit)

## How to run
1. Copy `.env.example` to `.env` and fill in your Postgres details
2. `pip install -r requirements.txt`
3. Put the Olist CSVs in `data/raw/`
4. `python ingestion/load_olist.py`
5. `python ingestion/simulate_changes.py` (run any time to generate changes)

## Day 2: ADF incremental load

Pipeline: `pl_incremental_bronze`
Lookup (control table) → ForEach table: Lookup new watermark → Copy changed rows to
ADLS bronze as Parquet → Update watermark

Bronze layout: `bronze/<table>/load_date=YYYY-MM-DD/<table>_<pipelineRunId>.parquet`

### Results
| Run | orders | order_items | order_payments | other 5 tables |
|---|---|---|---|---|
| Full load | 99,841 | 113,090 | 104,307 | full tables |
| After simulator | 288 | 240 | 211 | 0 |
| Rerun, no changes | 0 | 0 | 0 | 0 |

Incremental run copied 739 rows instead of reloading ~553,000.

### Design decisions
- **Watermark upper bound:** the new watermark (max `updated_at`) is captured
  *before* the copy and used as an upper bound, so rows written during a copy
  are picked up by the next run instead of being missed.
- **Safe reruns:** the watermark is updated only after a successful copy, so a
  failed run can be rerun without losing or duplicating data.
- **Idempotent:** rerunning with no source changes copies 0 rows.
- **Security:** ADF writes to ADLS with its managed identity (no storage keys);
  Neon connection uses SSL.
- **Time zone:** all timestamps are UTC.

### Next improvements
- Skip the copy when the watermark hasn't moved (avoids empty files)
- Failure alert email

## Day 3: Failure handling, alerts, bronze Delta tables

### Failure handling
- Forced a failure with a non-existent table in the control table: the 8 real tables
  loaded, and only the failed table's watermark stayed unchanged.
- Tables can be paused with `is_active = false` without editing the pipeline.
- Azure Monitor alert emails me on any failed pipeline run (tested, fired and resolved).

### Databricks + Unity Catalog (see `databricks/00_setup.sql`)
- Access Connector (managed identity) → storage credential `cred_olist_adls`
  → external locations `ext_landing` (bronze container) and `ext_lakehouse`.
  No storage keys anywhere.
- Catalog `olist` (managed location in the `lakehouse` container) with schemas
  bronze / silver / gold.
- File events skipped; Auto Loader uses directory listing (fine at this volume).

### Auto Loader → bronze Delta (`databricks/01_bronze_autoloader.py`)
- `trigger(availableNow=True)`: loads only new files, then stops (serverless-friendly).
- Audit columns `_ingested_at` and `_source_file`; `load_date` from the folder partition.
- Bronze keeps every version of a row; silver will deduplicate.

| Table | First load | Rerun | After end-to-end test |
|---|---|---|---|
| orders | <first_load> | same | 100,703 |
| order_items | <first_load> | same | 113,795 |
| order_payments | <first_load> | same | 104,937 |
| order_reviews | 99,224 | same | 99,224 |
| customers | 99,441 | same | 99,441 |
| products | 32,951 | same | 32,951 |
| sellers | 3,095 | same | 3,095 |
| category_translation | 71 | same | 71 |

## Day 4: Silver layer (`databricks/02_silver_merge.py`)

- Streaming read of bronze Delta (availableNow + checkpoint) → foreachBatch → clean →
  keep latest version per key (row_number by updated_at, _ingested_at) → MERGE into
  olist.silver.*. Older versions can never overwrite newer ones.
- Keys: orders (order_id); order_items (order_id, order_item_id); order_payments
  (order_id, payment_sequential); order_reviews (review_id, order_id); customers,
  products, sellers, category_translation on their IDs.
- Cleaning: zip prefixes restored to 5 characters with leading zeros, city/state
  standardised, misspelt columns renamed, money as decimal(10,2), blank text → NULL,
  rows with null keys dropped.

### Results
| Run | Bronze orders | Silver orders | Source orders |
|---|---|---|---|
| First silver load | 100,703 | 100,441 | 100,441 |
| After end-to-end test | 100,993 | 100,641 | 100,641 |

- End-to-end test: +290 rows in bronze (200 new orders + 90 new versions), exactly
  +200 in silver — updates changed existing rows instead of adding duplicates.
- Reconciliation: silver matches the source exactly for orders, order_items,
  order_payments and order_reviews.
- Data quality: 0 duplicate keys in every silver table.
- Rerun with no new bronze rows: 0 changes.

![Bronze vs silver for one order](docs/bronze_vs_silver.png)

## Day 5: LLM enrichment of reviews (`databricks/03_reviews_enrichment.py`)

### What it does
For each review with text: English translation, sentiment (positive/neutral/negative),
a score from -1 to 1, and one complaint topic from a fixed list of 9
(late_delivery, damaged_item, wrong_item, missing_item, product_quality,
seller_communication, refund_or_return, other, none).

### How
- `ai_query()` calls **Meta Llama 3.3 70B Instruct** (Databricks-hosted, pay-per-token)
  directly from SQL. Chosen for strong Portuguese→English translation and reliable
  structured output at a fraction of premium-model cost.
- Cross-Geo processing is allowed (pay-per-token models for India-region workspaces);
  acceptable for this public dataset; customer data would need a data-residency check.
- **Structured output:** the model must return a fixed 4-field JSON.
- **Staging first:** raw responses are saved to `_llm_staging` once, so Spark's lazy
  evaluation can never call the LLM twice for the same batch.
- **Validation:** allowed sentiment values, score in range, topic from the list,
  translation not empty. Valid rows are MERGEd into `olist.silver.reviews_enriched`;
  invalid rows go to `reviews_quarantine` with the raw response.
- **Cache:** SHA-256 hash of the review text + anti-join, so each review is sent once;
  changed or new reviews are picked up; failed ones are retried.
- **Run log:** every run is recorded in `llm_run_log` (sent / ok / failed / est. tokens).
- Only reviews with text are sent (most Olist reviews are star-only).

### Results (500-review sample)
| Run | Sent | OK | Failed | Est. input tokens |
|---|---|---|---|---|
| 1 | 500 | 475 | 25 | 67,086 |
| 2 (retry failures only) | 25 | 25 | 0 | 5,485 |
| 3 (cache test) | 0 | 0 | 0 | 0 |
| **Total** | 525 | **500 / 500** | **0 still failing** | 72,571 |

### Quality
- Sentiment vs star rating agreement: **90%** (1–2★ vs negative, 4–5★ vs positive).
- Translations faithful, including slang, ALL CAPS and missing accents.
- Known weakness: misspelt words (e.g. "sait" for "site" translated as "shoe").
- Limitation: one topic per review; multi-issue reviews keep only one.
  Possible improvement: `complaint_topics ARRAY<STRING>`.

### Issues found and fixed
1. **All 500 initially quarantined.** The stored raw responses showed the model returned
   flat JSON instead of the requested wrapper. Made the parser accept both shapes and
   re-validated, with zero extra LLM calls.
2. **95% valid after that (475/500).** Quarantine showed missing fields and stray
   characters in topics. Added an "all four fields required" rule with a complete
   example to the prompt, and cleaned values with a regex before validating.
3. **Retry:** re-sent only the 25 failures (cache skipped 475) → 25/25 valid.

### Business findings (sample)
- 60% of reviews with text are fully positive.
- Top complaint: **late delivery (62)**, then product quality (43), missing item (27),
  wrong item (25), damaged item (14). Delivery problems outweigh product problems.

### Simulator
`simulate_changes.py` now also adds up to 50 Portuguese reviews per run for delivered
orders without a review.
- End-to-end review flow: simulator added 50 reviews → ADF copied 50 → bronze and
  silver order_reviews both 99,274, matching the source.