-- Silver: typed and validated patients and conditions, and the SCD Type 2 patient history.

-- Patient dates arrive in two layouts: ISO (2001-02-18) in the base files and M/d/yy (7/31/39)
-- in the change batch. Both are parsed. Spark reads a two-digit year as 20yy, so a parsed date
-- later than today is moved back one century (7/31/39 -> 1939-07-31). Two-digit years stay
-- ambiguous for people born more than 100 years ago; valid_lifespan records the cases it catches.
-- Age is not stored here: a streaming table computes each row once, so an age column would
-- freeze at ingestion time. The gold views compute it at every refresh.
CREATE OR REFRESH STREAMING TABLE ${silver_schema}.patients_silver
(
  patient_id STRING,
  birthdate DATE,
  deathdate DATE,
  full_name STRING,
  city STRING,
  state STRING,
  gender STRING,
  ingestion_time TIMESTAMP,
CONSTRAINT valid_patient_id EXPECT (patient_id IS NOT NULL) ON VIOLATION DROP ROW,
CONSTRAINT valid_gender EXPECT (gender IN ('M', 'F')) ON VIOLATION DROP ROW,
CONSTRAINT valid_birthdate EXPECT (birthdate IS NOT NULL),
CONSTRAINT valid_lifespan EXPECT (deathdate IS NULL OR deathdate >= birthdate)
)
TBLPROPERTIES (
  'quality' = 'silver'
)
AS
SELECT
  patient_id,
  CASE WHEN birthdate_parsed > CURRENT_DATE() THEN ADD_MONTHS(birthdate_parsed, -1200) ELSE birthdate_parsed END AS birthdate,
  CASE WHEN deathdate_parsed > CURRENT_DATE() THEN ADD_MONTHS(deathdate_parsed, -1200) ELSE deathdate_parsed END AS deathdate,
  full_name,
  city,
  state,
  gender,
  ingestion_time
FROM (
  SELECT
    Id AS patient_id,
    COALESCE(TRY_TO_DATE(BIRTHDATE, 'yyyy-MM-dd'), TRY_TO_DATE(BIRTHDATE, 'M/d/yy')) AS birthdate_parsed,
    COALESCE(TRY_TO_DATE(NULLIF(DEATHDATE, ''), 'yyyy-MM-dd'), TRY_TO_DATE(NULLIF(DEATHDATE, ''), 'M/d/yy')) AS deathdate_parsed,
    CONCAT(FIRST, ' ', LAST) AS full_name,
    CITY AS city,
    STATE AS state,
    GENDER AS gender,
    ingestion_time
  FROM STREAM(${bronze_schema}.patients_bronze)
);



-- is_active is a BOOLEAN (no end date = still active); condition_status keeps the readable
-- label. condition_category is the SNOMED CT semantic tag at the end of the description,
-- e.g. "disorder", "finding", "situation", so clinical disorders can be told apart from
-- social findings such as "Full-time employment (finding)".
CREATE OR REFRESH STREAMING TABLE ${silver_schema}.conditions_silver
(
  patient_id STRING,
  encounter_id STRING,
  condition_code STRING,
  condition_description STRING,
  condition_category STRING,
  start_date DATE,
  end_date DATE,
  is_active BOOLEAN,
  condition_status STRING,
  ingestion_time TIMESTAMP,
CONSTRAINT valid_patient_id EXPECT (patient_id IS NOT NULL) ON VIOLATION DROP ROW,
CONSTRAINT valid_condition_description EXPECT (condition_description IS NOT NULL) ON VIOLATION DROP ROW,
CONSTRAINT valid_start_date EXPECT (start_date IS NOT NULL)
)
TBLPROPERTIES (
  'quality' = 'silver'
)
AS
SELECT
  PATIENT AS patient_id,
  ENCOUNTER AS encounter_id,
  CODE AS condition_code,
  DESCRIPTION AS condition_description,
  NULLIF(REGEXP_EXTRACT(DESCRIPTION, '[(]([^()]+)[)]$', 1), '') AS condition_category,
  TRY_TO_DATE(START, 'yyyy-MM-dd') AS start_date,
  TRY_TO_DATE(NULLIF(STOP, ''), 'yyyy-MM-dd') AS end_date,
  NULLIF(STOP, '') IS NULL AS is_active,
  CASE WHEN NULLIF(STOP, '') IS NULL THEN 'Active' ELSE 'Resolved' END AS condition_status,
  ingestion_time
FROM STREAM(${bronze_schema}.conditions_bronze);



-- Load the change batch (./init.sh --load-delta) after the initial run so its rows get a
-- later ingestion_time than the base rows they replace.
CREATE OR REFRESH STREAMING TABLE ${silver_schema}.patients_scd2
COMMENT 'SCD Type 2 history of patient records'
TBLPROPERTIES (
  'quality' = 'silver'
);

APPLY CHANGES INTO ${silver_schema}.patients_scd2
FROM STREAM(${silver_schema}.patients_silver)
KEYS (patient_id)
SEQUENCE BY ingestion_time
COLUMNS * EXCEPT (ingestion_time)
STORED AS SCD TYPE 2;
