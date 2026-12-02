-- Bronze: raw patient and condition files from the landing volume, every column read as a
-- string (no type inference), plus ingestion time and file metadata.
-- ${landing_path} and ${bronze_schema} come from the pipeline configuration
-- (Lab.pipeline_spec in lab/lab_helpers.py).

CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.patients_bronze
COMMENT "Raw patient records (Synthea synthetic EHR extract)"
TBLPROPERTIES (
  'quality' = 'bronze'
)
AS
SELECT
  *,
  current_timestamp() AS ingestion_time,
  _metadata
FROM STREAM read_files(
  '${landing_path}/patients',
  format => 'csv',
  header => true,
  inferColumnTypes => false
);



CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.conditions_bronze
COMMENT "Raw condition records (Synthea synthetic EHR extract)"
TBLPROPERTIES (
  'quality' = 'bronze'
)
AS
SELECT
  *,
  current_timestamp() AS ingestion_time,
  _metadata
FROM STREAM read_files(
  '${landing_path}/conditions',
  format => 'csv',
  header => true,
  inferColumnTypes => false
);
