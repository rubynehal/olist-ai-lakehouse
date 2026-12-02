-- =====================================================================
-- 00_setup.sql
-- One-time Unity Catalog setup for the Olist lakehouse.
-- Run in a Databricks SQL Editor or a notebook (%sql), as the workspace admin.
-- =====================================================================

-- ---------------------------------------------------------------------
-- Prerequisites (done outside Databricks, see README):
-- 1. Storage account stolistlakenj28244 (ADLS Gen2, hierarchical namespace)
--    with containers: bronze (ADF landing zone) and lakehouse (Delta tables).
-- 2. Access Connector for Azure Databricks: ac-olist-databricks
--    (system-assigned managed identity).
-- 3. Role "Storage Blob Data Contributor" for the connector's identity
--    on the storage account.
-- 4. Storage credential cred_olist_adls created in Catalog Explorer,
--    type Azure Managed Identity, pointing to the access connector ID.
-- ---------------------------------------------------------------------

-- 1. External locations: storage paths Unity Catalog may access,
--    using the credential above.

-- Landing zone: raw Parquet files written by ADF
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_landing
  URL 'abfss://bronze@stolistlakenj28244.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_olist_adls)
  COMMENT 'ADF landing zone: raw Parquet files per table and load_date';

-- Lakehouse: Unity Catalog managed Delta tables + Auto Loader checkpoints
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_lakehouse
  URL 'abfss://lakehouse@stolistlakenj28244.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_olist_adls)
  COMMENT 'Unity Catalog managed Delta tables for the olist catalog';

-- Note: file events (Event Grid + storage queues) are not enabled.
-- Auto Loader uses directory listing, which is efficient at this volume.

-- 2. Catalog with its managed tables stored in our own storage
CREATE CATALOG IF NOT EXISTS olist
  MANAGED LOCATION 'abfss://lakehouse@stolistlakenj28244.dfs.core.windows.net/olist'
  COMMENT 'Olist e-commerce lakehouse';

-- 3. Medallion schemas
CREATE SCHEMA IF NOT EXISTS olist.bronze COMMENT 'Raw data as ingested, every version kept';
CREATE SCHEMA IF NOT EXISTS olist.silver COMMENT 'Cleaned, deduplicated, typed data';
CREATE SCHEMA IF NOT EXISTS olist.gold   COMMENT 'Business-ready star schema (dbt)';

-- 4. Checks
SHOW EXTERNAL LOCATIONS;
SHOW SCHEMAS IN olist;
LIST 'abfss://bronze@stolistlakenj28244.dfs.core.windows.net/orders/';