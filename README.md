# Olist AI Lakehouse on Azure

An end-to-end data platform for the [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
(~100k orders, 2016–2018): incremental ingestion from Postgres, a bronze/silver/gold lakehouse on
Azure Databricks, **LLM enrichment of 42k Portuguese customer reviews**, a tested dbt star schema
with SCD Type 2, automated data-quality monitoring, CI, and consumption through **Genie
(text-to-SQL)** and **Power BI**.

**One click in ADF runs the whole pipeline in about 6 minutes:** new source rows → bronze →
silver → LLM enrichment → dbt build and 39 tests → health checks → email alert if anything looks wrong.

## Highlights
| Area | What I built | Result |
|---|---|---|
| Ingestion | Metadata-driven ADF pipeline with watermarks and a control table (8 tables) | Only changed rows are copied; adding a table is one control-table row |
| Lakehouse | Auto Loader → bronze, streaming MERGE → silver (dedup, SCD1), Unity Catalog | Bronze keeps every version, silver keeps the current row; row counts reconcile with the source |
| AI enrichment | `ai_query` with Llama 3.3 70B: English translation, sentiment, complaint topic | 42,840 reviews, **99.98% coverage**, invalid outputs quarantined, cached by text hash, ~₹0.04 per review |
| AI evaluation | 100 blind hand labels, prompt versions compared | 91% agreement with star ratings; v3 prompt rejected (no gain, more tokens) |
| Gold | dbt star schema (4 dims, 3 facts) with an SCD2 customer snapshot | Historical orders keep the address valid at the time; tested end to end |
| Data quality | 39 dbt tests (4 custom), source freshness, 8 behavioural health checks | A test found 254 payment mismatches, traced to installment interest (98.7%) |
| Monitoring | Health checks with an LLM-written summary and a SQL alert | Caught a real shift on its first automated run (64.2% vs 31.4% negative reviews) |
| Orchestration | ADF triggers a 6-task Databricks job through a managed identity | No stored secrets; least-privilege service principal |
| CI | GitHub Actions builds every dbt change in an isolated `ci` schema | A broken change turned CI red and never reached `main` |
| Text-to-SQL | Genie space measured with 10 benchmark questions | **7/10 → 10/10**, including a regression found and fixed |
| BI | Power BI report (PBIP) on the same definitions | Every measure validated against SQL ground truth; 2 DAX bugs caught |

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
## What the data shows
- **Late deliveries cost about 1.7 stars:** 2.57★ for late orders vs 4.29★ on time.
- **Late rates spike after peak sales** (Black Friday 2017, Feb–Mar 2018) and are highest in the
  North/Northeast (Maranhão ~20%), far from the São Paulo seller base.
- **Late delivery is the most frequent complaint**, but **missing items lead among negative
  reviews**, a nuance only the LLM enrichment revealed.
- São Paulo generates R$ 5.2M of R$ 13.4M revenue (Jan 2017 – Aug 2018), almost 3× Rio.

| Sales overview | Delivery & reviews |
|---|---|
| ![Sales](docs/powerbi_sales.png) | ![Delivery](docs/powerbi_delivery_reviews.png) |

## Tech stack
**Azure:** Data Factory, ADLS Gen2, Databricks (Unity Catalog, serverless jobs and SQL warehouse,
Auto Loader, Delta Lake, AI Functions, Genie), Entra ID managed identity, Cost Management
**Data:** PySpark, Spark SQL, dbt Core + dbt-databricks, dbt_utils, PostgreSQL (Neon)
**AI:** Llama 3.3 70B via `ai_query`, structured outputs, prompt evaluation, LLM-written alerts
**BI:** Power BI (Import mode, DAX, PBIP/TMDL), Databricks Genie
**Engineering:** GitHub Actions, ADF Git integration, branch rulesets, secrets management

## Repository layout
| Folder | Contents |
|---|---|
| `ingestion/` | Loads Olist CSVs into Postgres; `simulate_changes.py` creates new orders, updates and reviews |
| `adf/` | ADF pipeline, datasets, linked services and trigger (committed by ADF Git integration) |
| `databricks/` | Setup SQL, the 4 job notebooks, the alert query, the job definition |
| `dbt/` | Gold models, SCD2 snapshot, 39 tests, CI profile |
| `genie/` | Genie instructions and the 10 benchmark questions with ground truth |
| `powerbi/` | Power BI project (model and report as text) |
| `docs/` | Screenshots, hand labels, the day-by-day build log |

## How to run it
1. **Source:** create a Postgres database (I used Neon's free tier), copy `.env.example` to `.env`,
   fill in the connection, then run `python ingestion/load_olist.py`.
2. **Azure:** a resource group with ADLS Gen2 (hierarchical namespace), Data Factory and a
   Premium Databricks workspace. Import the ADF pipeline from `adf/` and point its linked
   services to your Postgres and storage.
3. **Databricks:** run `databricks/00_setup.sql` (storage credential, external locations, catalog
   `olist`), import the notebooks, and create the job from `databricks/jobs/olist_daily.yml`.
4. **dbt:** `pip install -r requirements.txt`, create `~/.dbt/profiles.yml` for your SQL warehouse
   (token from an environment variable), then `cd dbt && dbt deps && dbt build`.
5. **Run end to end:** `python ingestion/simulate_changes.py`, then trigger the ADF pipeline.

Secrets live only in `.env` (git-ignored), environment variables, GitHub secrets and managed
identities. Nothing sensitive is committed.

## Cost
Built on an Azure free-trial credit. Total spent: **₹[X]** (≈ $[X]). Biggest items:
[interactive compute / SQL warehouse]. The LLM enrichment of 42,840 reviews cost about
**₹[X]**. One full pipeline run costs about ₹[X]. See Part E for how these were measured.

## What I would improve next
- Databricks Asset Bundles to deploy the job and notebooks from Git
- A service principal with OAuth instead of a personal access token for CI
- ADF polling the job status, so one place shows the whole pipeline's result
- A retry cap for reviews that always fail LLM validation
- Unity Catalog lineage and tags for PII columns

## Build log
The full day-by-day build with design decisions, numbers and screenshots is in
[`docs/build_log.md`](docs/build_log.md).

