-- Databricks SQL Alert "Olist data health"
-- Condition: first row, n_anomalies > 0  →  email once until status is OK
-- Schedule: daily 09:00 Asia/Kolkata
SELECT run_ts, n_anomalies, anomalies, summary
FROM olist.ops.data_health_summary
ORDER BY run_ts DESC
LIMIT 1