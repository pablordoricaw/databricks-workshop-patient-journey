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
-- Same rules as the data quality report (lab/data_quality_report/dq_report.py):
-- written = output rows + upserted rows (the AUTO CDC flow behind patients_scd2 reports only upserts),
-- failure rate = dropped / (written + dropped).
WITH latest_update AS (
  SELECT origin.update_id AS update_id
  FROM IDENTIFIER(:event_log_table)
  WHERE event_type = 'create_update'
  ORDER BY timestamp DESC
  LIMIT 1
),
per_table AS (
  SELECT
    SPLIT_PART(origin.flow_name, '.', -1) AS table_name,
    SUM(COALESCE(TRY_CAST(details:flow_progress.metrics.num_output_rows AS BIGINT), 0)) AS output_records,
    SUM(COALESCE(TRY_CAST(details:flow_progress.metrics.num_upserted_rows AS BIGINT), 0)) AS upserted_records,
    SUM(COALESCE(TRY_CAST(details:flow_progress.data_quality.dropped_records AS BIGINT), 0)) AS dropped_records
  FROM IDENTIFIER(:event_log_table)
  WHERE event_type = 'flow_progress'
    AND origin.update_id IN (SELECT update_id FROM latest_update)
    AND origin.flow_name IS NOT NULL
    AND origin.flow_name != 'pipelines.flowTimeMetrics.missingFlowName'
  GROUP BY ALL
)
SELECT
  table_name,
  output_records,
  upserted_records,
  output_records + upserted_records AS written_records,
  dropped_records,
  dropped_records / NULLIF(output_records + upserted_records + dropped_records, 0) AS failure_rate
FROM per_table
ORDER BY dropped_records DESC, table_name
