# Olist AI-Enriched Lakehouse (Azure)

Migrating a legacy PostgreSQL source to an Azure lakehouse
(ADF → ADLS Gen2 → Databricks → dbt → Power BI), with LLM enrichment.

## Progress
- Day 1: Azure resources, Neon Postgres source, Olist loaded, change simulator
- Day 2: ADF metadata-driven incremental pipeline (watermarks) → ADLS bronze Parquet; pipeline JSON in /adf
- Day 3: Failure test + email alerts; Unity Catalog setup; Auto Loader bronze Delta tables
- Day 4: Silver layer — cleaning, dedup, incremental MERGE, reconciliation with source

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