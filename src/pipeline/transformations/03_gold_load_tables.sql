-- Gold: current patient records (open SCD2 rows) joined to their conditions.
-- Age is computed at every refresh, as of the death date for deceased patients.

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.patients_conditions
COMMENT 'Current patient records with their medical conditions'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  p.patient_id,
  p.full_name,
  p.gender,
  CAST(FLOOR(MONTHS_BETWEEN(COALESCE(p.deathdate, CURRENT_DATE()), p.birthdate) / 12) AS INT) AS age,
  p.deathdate IS NOT NULL AS is_deceased,
  p.city,
  p.state,
  c.condition_code,
  c.condition_description,
  c.condition_category,
  c.is_active,
  c.condition_status,
  c.start_date,
  c.end_date
FROM
  ${silver_schema}.patients_scd2 p
JOIN
  ${silver_schema}.conditions_silver c
ON
  p.patient_id = c.patient_id
WHERE
  p.__END_AT IS NULL;



-- Active conditions among living patients, by city. Each patient counts once per condition
-- and city, so a patient with several open rows for the same condition does not skew the
-- count or the average age.
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.active_conditions_summary
COMMENT 'Active medical conditions among living patients, by city, with patient count and average age'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  condition_description,
  condition_category,
  city,
  COUNT(*) AS patient_count,
  ROUND(AVG(age), 1) AS avg_patient_age
FROM (
  SELECT DISTINCT
    c.condition_description,
    c.condition_category,
    p.city,
    p.patient_id,
    FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), p.birthdate) / 12) AS age
  FROM
    ${silver_schema}.conditions_silver c
  JOIN
    ${silver_schema}.patients_scd2 p
  ON
    c.patient_id = p.patient_id
  WHERE
    c.is_active
    AND p.__END_AT IS NULL
    AND p.deathdate IS NULL
)
GROUP BY
  condition_description,
  condition_category,
  city;
