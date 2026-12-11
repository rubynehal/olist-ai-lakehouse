## Architecture
```mermaid
flowchart LR
    subgraph SRC["Source"]
        PG[("Neon Postgres<br/>8 Olist tables<br/>+ change simulator")]
    end

    subgraph AZ["Azure"]
        ADF["ADF pipeline<br/>metadata-driven<br/>incremental watermarks"]
        ADLS[("ADLS Gen2<br/>landing zone<br/>Parquet")]
    end

    subgraph DBX["Azure Databricks · Unity Catalog"]
        BR["Bronze<br/>Auto Loader"]
        SI["Silver<br/>streaming MERGE<br/>dedup + cleaning"]
        AI["LLM enrichment<br/>ai_query · Llama 3.3 70B<br/>translation, sentiment, topic"]
        GO["Gold · dbt<br/>star schema + SCD2<br/>39 tests"]
        HC["Data health checks<br/>8 rules + LLM summary"]
    end

    subgraph USE["Consumption"]
        GE["Genie<br/>text-to-SQL"]
        PBI["Power BI<br/>PBIP report"]
        MAIL["Email alert"]
    end

    GH["GitHub Actions<br/>dbt CI in ci schema"]

    PG --> ADF --> ADLS --> BR --> SI --> AI --> GO --> HC --> MAIL
    GO --> GE
    GO --> PBI
    ADF -. "triggers job via managed identity" .-> BR
    GH -. "tests every dbt change" .-> GO
```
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
- Day 6: Hand-labelled evaluation (100 reviews), prompt v2 vs v3 comparison, cost analysis by meter,
  full batched LLM enrichment of 42,737 reviews (99.98% coverage), end-to-end test
- Day 7: dbt gold layer — star schema (4 dims, 3 facts) + SCD Type 2 customer snapshot, tested end to end
- Day 8: dbt data quality (39 tests incl. 4 custom), source freshness, docs persisted to Unity Catalog, lineage graph. Daily data health check (8 checks) with an LLM-written alert email
- Day 9: orchestration (ADF → Databricks Job via managed identity), end-to-end test, dbt CI with GitHub Actions
- Day 10: Genie text-to-SQL on gold, evaluated with 10 benchmark questions (7/10 → 10/10)
- Day 11: Power BI report on gold (star-schema model, shared DAX definitions validated against the Genie benchmarks)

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

## Day 6: Evaluation, cost analysis and full enrichment

### 1. Evaluation against 100 hand-labelled reviews
- Labelled 100 reviews **blind** (without seeing model output), following written rules
  for edge cases. Machine translation was used only to read the Portuguese; every label
  was my own judgement. Labels: `docs/review_labels.csv`.
- Compared model output with my labels on three metrics:

| Prompt | Change | Sentiment | Topic | Complaint detection | Input tokens / review |
|---|---|---|---|---|---|
| v2 | all four fields required + one complete example | 79% | 62%* | 79% | ~202 |
| v3 | "any problem → its topic", "none only if no problem", polite-but-failed = negative | 79% | 60% | 79% | ~244 |

\*First pass showed 40% topic accuracy. Error analysis found 22 of my own labels used
`other` / `product_quality` for reviews with **no complaint**, against the written rule
("topic = main complaint, else none"). I corrected those against the rule, without viewing
model output, which gave 62%.

- **v3's targeted rule did not reduce** the "complaint vs none" disagreements. On review,
  most of these are borderline (mild remarks such as "haven't installed it yet").
  I stopped iterating to avoid overfitting the prompt to a 100-review evaluation set.
- **Chose v2:** equal accuracy at ~17% fewer input tokens (~1.7M tokens saved on the full run).
- A `prompt_version` column records which prompt produced each row (v2: 42,637, v3: 100).

### 2. Cost analysis before scaling
- Test batch of 2,000 reviews: 1,998 ok, 2 failed (0.1%), 2.1 minutes.
- Azure Cost analysis by **meter** for Dec 7–8 (Databricks):

| Meter | Cost | What it is |
|---|---|---|
| Interactive Serverless Compute | ₹1,314 | notebook sessions left connected while working |
| Serverless SQL | ₹303 | SQL warehouse (SQL Editor, table upload/previews) |
| **Serverless Realtime Inferencing** | **₹99** | **the LLM calls themselves (~2,600 reviews)** |
| Automated Serverless Compute | ₹19 | job-style compute |

- **Finding:** the LLM was only ~6% of the cost (~₹0.04 per review). Most spend was
  idle/interactive compute. Fixes: detach notebooks when idle, run ad-hoc SQL in
  notebooks instead of the warehouse, and run long jobs as scheduled Jobs (cheaper
  automated compute).
- Free credit ~₹17,000 (expires Dec 30); the full run was estimated at ~₹1,700–1,850,
  leaving a large reserve for the rest of the pipeline. Budget alert added.

### 3. Full batched run
- Batches of 2,000 reviews. Each batch is called, validated, merged and logged before
  the next starts, so a crash loses at most one batch, and a rerun resumes from the cache.
- Reviews that fail are skipped for the rest of that job (no endless retries) and retried
  on the next run.

| Reviews with text | Enriched | Not enriched | Coverage | Batches | Duration | Failure rate | Est. input tokens |
|---|---|---|---|---|---|---|---|
| 42,747 | **42,737** | 10 | **99.98%** | 21 + 1 retry | **21.4 min** | **0.025%** | 8.1M |

- Batch time fell from 2.1 to ~0.8 minutes as the model endpoint scaled.
- The 10 reviews that are not enriched failed in both the main run and the retry
  (consistent failures, e.g. very short or symbol-only text). Kept in quarantine.
- **Sentiment vs customer star rating across 39,089 reviews: 91%** (500-sample: 90%),
  so quality held at full scale.
- Real LLM cost of the full run: ₹X per 1,000 reviews (Azure Cost analysis, Dec 8).

### 4. Findings: what customers complain about (42,737 reviews with text)

| Complaint topic | Reviews | % |
|---|---|---|
| none | 26,445 | 61.9% |
| late_delivery | 4,195 | 9.8% |
| missing_item | 3,816 | 8.9% |
| product_quality | 3,268 | 7.6% |
| wrong_item | 2,432 | 5.7% |
| damaged_item | 1,023 | 2.4% |
| other | 635 | 1.5% |
| seller_communication | 547 | 1.3% |
| refund_or_return | 376 | 0.9% |

| Group | Share |
|---|---|
| No complaint | 61.9% |
| Delivery problems (late + missing) | **18.7%** |
| Product problems (quality + wrong + damaged) | 15.7% |
| Service problems (seller communication + refund/return) | 2.2% |

**Insight:** 38% of written reviews contain a complaint. Delivery problems outweigh
product problems, so logistics is the biggest lever for customer satisfaction.

### 5. End-to-end test
- Simulator added 50 Portuguese reviews → ADF → bronze and silver `order_reviews` 99,324
  → the enrichment loop sent **only the 50 new reviews** (plus the 10 known-failing
  retries) → all 50 enriched correctly, for example:

| Review | Sentiment | Topic |
|---|---|---|
| Mandei várias mensagens e o vendedor nunca respondeu. | negative | seller_communication |
| A caixa estava amassada e o produto chegou quebrado. | negative | damaged_item |
| O material é muito fino e rasgou na primeira semana. | negative | product_quality |
| Chegou antes do prazo, recomendo a loja! | positive | none |

- The full chain (Neon → ADF → bronze → silver → LLM) is incremental end to end:
  every step processes only new data.

### Lessons learned
1. **Measure the cost by meter before optimising:** the model was not the main cost.
2. **Evaluate against human labels, and check the labels too:** the first 40% topic
   score was mostly a labelling-rule problem.
3. **Stop prompt-tuning when evidence says it isn't helping**, to avoid overfitting
   to the evaluation set.
4. **Batch + cache + quarantine** made a 40,000-call job safe to run, stop and resume.

## Day 7: Gold layer with dbt (`dbt/`)

dbt Core 1.12 + dbt-databricks 1.13 builds a star schema in `olist.gold` from silver, on a
serverless SQL warehouse. The connection profile lives in `~/.dbt/profiles.yml` (outside the
repo); the token is a least-privilege, SQL-scoped personal access token read from an
environment variable, never committed.

### Models
| Model | Grain | Notes |
|---|---|---|
| dim_customer | one row per customer **version** | SCD Type 2 from a dbt snapshot (timestamp strategy on `updated_at`); surrogate key `customer_sk`; first version valid from 1900-01-01 so historical orders match |
| dim_product | one row per product | English category names via the translation table |
| dim_seller | one row per seller | |
| dim_date | one row per day, 2016–2027 | `date_key` = yyyyMMdd |
| fct_orders | one row per order | items and payments **pre-aggregated** before joining (avoids fan-out double counting); **point-in-time join** to the customer version valid at purchase; `delivery_days`, `is_late` |
| fct_order_items | one row per order item | revenue by product / category / seller |
| fct_reviews | one row per review | star rating + LLM translation, sentiment, complaint topic |

### Checks
| Model | Rows | vs silver |
|---|---|---|
| dim_customer | 99,441 → 99,444 after SCD2 test | ✅ |
| dim_product / dim_seller | 32,951 / 3,095 | ✅ |
| dim_date | 4,383 | 12 years |
| fct_orders | 101,041 | ✅ no fan-out |
| fct_order_items | 114,474 | ✅ |
| fct_reviews | 99,324 | ✅ |
- Orders without a customer version: **0**.

### SCD Type 2 test
Moved 3 customers to Campinas/SP in the source (Neon) → ADF copied exactly 3 rows →
bronze kept both versions (99,444) → silver overwrote them (Type 1, 99,441) →
`dbt snapshot` closed the old versions and opened new ones at the same timestamp.

| Customer | Version 1 (valid until change) | Version 2 (current) | Their 2017 order reports |
|---|---|---|---|
| 00012a2c… | Osasco, SP | Campinas, SP | Osasco, SP |
| 000161a0… | Itapecerica, **MG** | Campinas, **SP** | Itapecerica, **MG** |
| 0001fd61… | Nova Venecia, **ES** | Campinas, **SP** | Nova Venecia, **ES** |

Historical orders keep the address valid at the time, so "2017 revenue by state" stays
correct, and the order count is unchanged (101,041, no duplicates).

### First insight from gold
- Orders grew ~9x (800 in Jan 2017 → 6–7.5k/month in 2018); Black Friday (Nov 2017) peaked at 7,544.
- Late-delivery rate spiked after volume peaks: 13.8% (Nov 2017), 15.6% (Feb 2018),
  20.7% (Mar 2018), vs ~3–5% in normal months.
- Matches the LLM finding that late delivery is the #1 complaint (9.8% of written reviews).
- Sep–Oct 2018 are incomplete (the dataset ends) and excluded from trends.

## Day 8: Data quality and documentation

`dbt build` runs snapshot → models → tests in dependency order. Tests run right after the
model they check and before its children, so if a test fails on a dimension, the facts that
depend on it are skipped and bad data never reaches dashboards. For example, `fct_orders` is
built only after both SCD2 tests on `dim_customer` pass.

### Tests (39)
| Type | What it guards | Examples |
|---|---|---|
| unique / not_null | Primary keys | `fct_orders.order_id`, `dim_customer.customer_sk` |
| unique_combination_of_columns | Two-column keys | `(order_id, order_item_id)`, `(review_id, order_id)` |
| relationships | No orphans in the star schema | items → products, sellers, orders; orders → customer version; date keys → `dim_date` |
| accepted_values | Allowed categories | order status, LLM sentiment and complaint topic |
| accepted_range | Impossible numbers | price ≥ 0, review score 1–5, delivery days ≥ 0 (warn) |
| Custom: SCD2 | One current version per customer; no overlapping versions | `assert_one_current_version_per_customer`, `assert_no_overlapping_customer_versions` |
| Custom: payments vs items | Paid = items + freight (±1 BRL) | warns; errors above 1,000 orders |
| Custom: LLM coverage SLA | ≥ 99% of reviews with text are enriched | `assert_llm_enrichment_coverage` |
| Source freshness | Silver refreshed within 24 h (warn) / 72 h (error) | `dbt source freshness` |

**Latest run:** `PASS=46, WARN=1, ERROR=0, SKIP=0`. The full build (1 snapshot + 7 models + 39 tests)
runs in about 1 minute on a 2X-Small serverless SQL warehouse.

To prove the tests actually catch bad data, I removed `late_delivery` from the allowed complaint
topics. The test failed, reporting 1 invalid value (`late_delivery`, covering 4205 reviews),
then passed again once the value was restored. dbt's `accepted_values` returns one row per
distinct invalid value, not per record.

### What the tests found
`assert_payments_match_order_total` flagged **254 orders (0.25% of 101,041)** where the amount
paid differs from items + freight by more than 1 BRL:
- **237 paid more** (average difference +11.57 BRL across all 254). **234 of them (98.7%) used
  installments**, so the extra amount is installment interest on card payments.
- **17 paid less**, consistent with vouchers or discounts.

This is real business behaviour, not a pipeline bug, so the test **warns** rather than fails.
It still **errors above 1,000 orders**, which would catch a broken join or duplicated payments.
Failing rows are stored in `olist.gold_dbt_test__audit` for review.

A naive `unique` test on `review_id` would have failed: in Olist a few review ids cover several
orders, so reviews are tested on the pair `(review_id, order_id)`, the same key silver uses.

### Documentation
Every gold model and column has a description in `models/gold/_gold.yml`. `persist_docs`
writes them to Unity Catalog as table and column comments, so they are visible in Catalog
Explorer and to Genie / BI tools, not only in the dbt docs site.

![dbt lineage](docs/dbt_lineage.png)

## Day 8 (part 2): Data health monitoring with an LLM-written alert

`databricks/05_data_health.py` runs after each load and checks how the data **behaves**,
complementing dbt tests, which check rules.

| # | Check | Anomaly when |
|---|---|---|
| 1 | Hours since silver orders last changed | > 26 h (pipeline stale) |
| 2 | Orders added or changed in the last 24 h | 0, or > 5,000 (spike) |
| 3 | Distinct order ids in bronze − rows in silver | ≠ 0 |
| 4 | Rows in silver − rows in gold `fct_orders` | ≠ 0 (dbt has not run) |
| 5 | Reviews with text but no LLM enrichment | > 100 |
| 6 | Share of negative reviews in the last 24 h | > baseline + 15 pts (min 30 reviews) |
| 7 | Share of late-delivery complaints in the last 24 h | > baseline + 10 pts (min 30 reviews) |
| 8 | Orders where payments ≠ items + freight | > 500 (normal ≈ 254) |

Every result is appended to `olist.ops.data_health_log`, so trends are queryable. When at least
one check fails, **one** `ai_query` call to Llama 3.3 70B turns the results into a short
plain-English summary (what failed, likely cause, first thing to check), stored in
`olist.ops.data_health_summary`. A Databricks SQL Alert (`databricks/alerts/ops_health_latest.sql`)
emails it when `n_anomalies > 0`: once, then silent until the status returns to OK.

**Design choices**
- **SQL rules decide, the LLM only explains**, so alerting is deterministic and testable.
- **No anomalies → no LLM call**, so healthy days cost nothing extra.
- The prompt passes every number to the model and forbids inventing new ones.
- The baseline for checks 6–7 uses only data **before** the recent window, so a bad batch
  cannot hide inside its own baseline.

**Results**
- First run: all 8 checks OK (7.4 h since last load, 290 orders changed, layers in sync,
  10 unenriched reviews, 254 payment mismatches).
- Alert path tested with a forced anomaly: the LLM summary correctly reported 1 of 9 checks
  failed and named the test flag as the cause; the alert triggered and the email arrived;
  after resetting, the alert returned to OK.
  ## Day 9: Orchestration and CI

### One pipeline, one trigger
ADF `pl_incremental_bronze` copies changed rows from Postgres to the landing zone. On success,
a Web activity calls the Databricks Jobs API (`jobs/run-now`), authenticated with **ADF's
managed identity**. No token is stored anywhere. The identity is a Databricks service principal
(`adf-olist`) with only workspace access and **Can Manage Run** on this one job: no SQL access,
no admin, no data access. The job itself runs as its owner.

Databricks Job `olist_daily` (serverless, definition in `databricks/jobs/olist_daily.yml`):

| Task | Does | Depends on |
|---|---|---|
| bronze | Auto Loader: landing → bronze | – |
| silver | Streaming MERGE bronze → silver (dedup, SCD1) | bronze |
| enrich_reviews | LLM enrichment of new reviews (1 retry; fails if < 50% succeed) | silver |
| dbt_build | `dbt deps` + `dbt build` from GitHub `main`, pinned versions, on wh-olist | enrich_reviews |
| data_health | 8 behavioural checks + LLM summary | dbt_build |
| alert | SQL alert: one email if any check failed, silent until it recovers | data_health |

Job settings: failure email, 60-minute timeout, max 1 concurrent run. Streaming tasks call
`awaitTermination()`, so a task only succeeds once its data is fully written, and stream errors
fail the task instead of being hidden. Production notebooks contain only production logic;
experiments live in `_dev` copies. The ADF daily schedule (08:00 IST) exists but is stopped,
because the source only changes when the simulator runs. ADF is Git-integrated: authoring
changes are committed to `main`, and publishing writes ARM templates to `adf_publish`.

### End-to-end test
Simulator (200 new orders, 100 updates, 50 reviews) → **one ADF click** → whole job in **6 min 2 s**:

| | Before | After |
|---|---|---|
| silver orders | 101,041 | **101,241** (+200) |
| gold `fct_orders` | 101,041 | **101,241** (= silver) |
| enriched reviews | 42,790 | **42,840** (+50) |
| dbt | | `PASS=46 WARN=1 ERROR=0` |

Bronze grew by more than 200 because it keeps every version of updated orders, while silver
merges them into the current row.

**The monitoring caught a real shift on its first automated run:** 64.2% of the 53 new reviews
were negative vs a 31.4% baseline (the simulator's sample reviews are mostly complaints).
The health check flagged it, the LLM summarised it, and the alert emailed me:
"1 out of 8 checks failed. Negative review share anomaly means customers are unhappy … First
check the recent reviews to understand the cause." Late-delivery complaints rose too
(17% vs 9.8%) but stayed under their threshold. The payments test went from 254 to 255
mismatches, because the simulator clones existing orders, including installment orders.

### CI: dbt on every change
`.github/workflows/dbt-ci.yml` runs on every pull request and every push to `main` that
touches `dbt/`: `dbt deps` → `dbt debug` → `dbt build` into a separate **`ci` schema**, so CI
never writes to the gold tables the job and dashboards use. The snapshot is excluded for the
same reason (its target schema is production). Credentials come from GitHub encrypted
secrets, and dbt versions are pinned to match local development and the Databricks job.
Latest run on `main`: `PASS=45 WARN=1 ERROR=0`.

Proof: a pull request that removed an allowed complaint topic turned CI red
(`ERROR=1` on the accepted-values test) and was closed without merging.

![CI blocking a bad change](docs/ci_failed_pr.png)

### What I would improve next
- Use a service principal with OAuth instead of a personal access token for CI.
- Deploy the job with Databricks Asset Bundles instead of the UI.
- Have ADF poll the job status, so the ADF run reflects the whole pipeline's result.
- Cap retries for reviews that always fail (7 are currently retried once per run).
- Ask the LLM summary to quote each anomaly's value and baseline.

## Day 10: Natural-language analytics with Genie

A Databricks Genie space, **Olist Sales & Reviews Analyst**, lets business users ask questions
in plain English. Genie writes SQL against the 7 gold tables and runs it on `wh-olist`.

### What Genie is given (`genie/instructions.md`)
- Only the 7 documented gold tables. Table and column comments come from dbt (`persist_docs`, day 8).
- Business definitions: revenue = item price excl. freight, excluding canceled/unavailable orders;
  order counts include all statuses; late rate = share of delivered orders; `complaint_topic = 'none'`
  means no complaint.
- SCD2 rules (join customers only via `customer_sk`), the 8 star-schema joins (each already proven
  by a dbt `relationships` test), and 4 example queries that teach patterns. The examples are
  deliberately different from the benchmark questions.

### Evaluation (`genie/benchmarks.sql`)
10 questions with hand-written ground-truth SQL and expected results, written before seeing
Genie's answers.

| Version | Correct | What changed |
|---|---|---|
| Tables + dbt docs only | 7 / 10 | – |
| + instructions, joins, examples | 8 / 10 | 3 fixed, **2 regressed** |
| + revenue rule scoped correctly | **10 / 10** | regressions fixed |

- **Baseline failures were all missing business definitions**, not SQL skill: revenue computed from
  `payment_value` (incl. freight and installment interest); canceled orders included in revenue;
  `'none'` listed as a complaint topic. Joins, including the SCD2 point-in-time customer join, were
  already right from the documentation alone.
- **The first tuning caused 2 regressions:** a rule "revenue *and order counts* exclude canceled
  orders" made "orders placed in 2017" drop from 45,101 to 44,379. Scoping the rule to revenue fixed
  it. Without benchmarks, this silent change would have reached every user.
- **Genie's built-in judge is stricter than the business question:** it marked 4 correct answers as
  Bad because of rounding, relabelled booleans or extra columns. I reviewed each one against the
  results, and counted it as correct only when the numbers matched.
- I stopped after one fix round, to avoid overfitting the instructions to the benchmark questions.

**Insight from the benchmark answers:** late deliveries average **2.57 stars vs 4.29** on time, and
among negative reviews the top complaint is **missing items** (3,659), just ahead of late delivery
(3,391).

![Genie answer: complaints in 2018](docs/genie_answer_1.png)
![Genie answer: monthly orders chart](docs/genie_answer_2.png)
![Generated SQL](docs/genie_sql.png)
![Benchmarks after tuning](docs/genie_benchmarks.png)

Day 11: Power BI report

`powerbi/olist_report.pbip` is a Power BI Project: the model (TMDL) and the report (JSON) are
plain text in Git, so the DAX is reviewable. The imported data cache is git-ignored.
A PDF export is in `docs/olist_report.pdf`.

**Connection:** Azure Databricks connector → `wh-olist`, **Import mode**. The data is small and
refreshed daily by the job, so visuals are instant and the warehouse only runs during refresh.

**Model:** the dbt star schema with 6 many-to-one, single-direction relationships.
`fct_order_items` and `fct_reviews` are filtered through `fct_orders`, so date and customer
filters reach every fact without ambiguous paths. Customers join on `customer_sk`, so "revenue
by state" uses where the customer lived at the time of the order (SCD2). Power BI refused a
relationship on `customer_id`, because the SCD2 dimension has two rows for customers who moved.
`dim_date` is marked as the date table, and auto date/time is off.

**One set of business definitions across dbt, Genie and Power BI:**

| Measure | Definition |
|---|---|
| Revenue | Item price excl. freight, excluding canceled/unavailable orders |
| Orders | Distinct orders, all statuses |
| Late Rate % | Late ÷ delivered orders with a known delivery status |
| Negative Review % | Negative ÷ LLM-enriched reviews |
| Complaint Reviews | Enriched reviews whose topic is not `none` |

**Validated against SQL ground truth before building any pages** (the same answers Genie was
benchmarked on): orders in 2017 = 45,101; Jan 2018 revenue = 945,456; top category
health_beauty = 1,276,177; MA late rate 19.7%; review score late 2.57 vs on time 4.29;
installments 51.4%; complaint topics in negative reviews match exactly.

![Validation page](docs/powerbi_validation.png)

**Validation caught two DAX bugs:** `Late Rate %` showed 100% for every state, and every
complaint topic showed the same total. In both, a `CALCULATE` filter on a column replaced the
visual's own filter on that same column. Fixed with `KEEPFILTERS`, which intersects instead of
overwriting.

### Pages (Jan 2017 – Aug 2018; earlier and later months are incomplete)
**1. Sales overview:** revenue R$ 13.4M, ~99K orders, average order R$ 137, 51% paid in
installments. The monthly trend shows strong growth in 2017, the Black Friday peak in Nov 2017
and a plateau in 2018. São Paulo generates R$ 5.2M, almost 3× Rio de Janeiro.

![Sales overview](docs/powerbi_sales.png)

**2. Delivery and reviews:** the national late rate is 8.1% with 12.5 average delivery days.
The late rate spikes after Black Friday 2017 and again in Feb–Mar 2018 (above 20%); delivery
time fell from 16.9 to 7.7 days during 2018. Maranhão has the highest late rate (19.7%).
Late orders average **2.57★ vs 4.29★** on time. Late delivery is the most frequent complaint
overall, while missing items lead among negative reviews.

![Delivery and reviews](docs/powerbi_delivery_reviews.png)

Side finding: 408 reviews belong to orders marked delivered but with no delivery date. They
average 2.08★, so missing delivery tracking may hide real delivery failures.