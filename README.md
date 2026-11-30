# Olist AI-Enriched Lakehouse (Azure)

Migrating a legacy PostgreSQL source to an Azure lakehouse
(ADF → ADLS Gen2 → Databricks → dbt → Power BI), with LLM enrichment.

## Progress
- Day 1: Azure resources, Neon Postgres source, Olist loaded, change simulator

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