-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Pipeline event monitoring
-- MAGIC
-- MAGIC Ad-hoc queries over the pipeline event log. Set the widget to
-- MAGIC `<catalog>.<schema_prefix>logs.event_log_patient_journey`.
-- MAGIC
-- MAGIC **Note**: This notebook is not executed as part of the pipeline.

-- COMMAND ----------

CREATE WIDGET TEXT event_log_table DEFAULT 'clinical_data.logs.event_log_patient_journey';

-- COMMAND ----------

SELECT * FROM IDENTIFIER(:event_log_table) ORDER BY timestamp DESC LIMIT 10

-- COMMAND ----------

-- Rows written and rows dropped by expectations, per table, for the latest update.
-- Failure rate = dropped / (written + dropped).
WITH latest_update AS (
  SELECT origin.update_id AS update_id
  FROM IDENTIFIER(:event_log_table)
  WHERE event_type = 'create_update'
  ORDER BY timestamp DESC
  LIMIT 1
)
SELECT
  SPLIT_PART(e.origin.flow_name, '.', -1) AS table_name,
  SUM(e.details:flow_progress.metrics.num_output_rows::long) AS output_records,
  SUM(e.details:flow_progress.data_quality.dropped_records::long) AS dropped_records,
  SUM(e.details:flow_progress.data_quality.dropped_records::long)
    / NULLIF(SUM(e.details:flow_progress.metrics.num_output_rows::long)
             + SUM(COALESCE(e.details:flow_progress.data_quality.dropped_records::long, 0)), 0) AS failure_rate
FROM IDENTIFIER(:event_log_table) e
WHERE e.event_type = 'flow_progress'
  AND e.origin.update_id IN (SELECT update_id FROM latest_update)
  AND e.details:flow_progress.metrics.num_output_rows IS NOT NULL
GROUP BY ALL
ORDER BY dropped_records DESC
