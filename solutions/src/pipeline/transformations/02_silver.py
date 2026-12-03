# Silver: typed and validated patients and conditions, and the SCD Type 2 patient history.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = spark.conf.get("bronze_schema")
SILVER = spark.conf.get("silver_schema")


def blank_as_null(column):
    """The CSV column, with an empty string read as a missing value."""
    return F.nullif(F.col(column), F.lit(""))


def date_as(column, layout):
    """Parse a date in the given layout; NULL if it doesn't fit."""
    return F.call_function("try_to_date", column, F.lit(layout))


def patient_date(column):
    """Patient dates arrive in two layouts: ISO (2001-02-18) in the base files and M/d/yy (7/31/39) in the
    change batch. Both are parsed. Spark reads a two-digit year as 20yy, so a parsed date later than today is
    moved back one century (7/31/39 -> 1939-07-31). Two-digit years stay ambiguous for people born more than
    100 years ago; valid_lifespan records the cases it catches."""
    raw = blank_as_null(column)
    parsed = F.coalesce(date_as(raw, "yyyy-MM-dd"), date_as(raw, "M/d/yy"))
    return F.when(parsed > F.current_date(), F.add_months(parsed, -1200)).otherwise(parsed)


# Age is not stored here: a streaming table computes each row once, so an age column would freeze at
# ingestion time. The gold views compute it at every refresh.
@dp.table(
    name=f"{SILVER}.patients_silver",
    table_properties={"quality": "silver"},
    schema="""
        patient_id STRING,
        birthdate DATE,
        deathdate DATE,
        full_name STRING,
        city STRING,
        state STRING,
        gender STRING,
        ingestion_time TIMESTAMP,
        file_time TIMESTAMP
    """,
)
@dp.expect_or_drop("valid_patient_id", "patient_id IS NOT NULL")
# A warning (expect) counts the rows that fail it and keeps them. A drop (expect_or_drop) counts them and leaves them out.
# TODO-BEGIN: drop the patients whose gender is not M or F
@dp.expect_or_drop("valid_gender", "gender IN ('M', 'F')")
# TODO-STUB
# @dp.expect("valid_gender", "gender IN ('M', 'F')")
# TODO-END
@dp.expect("valid_birthdate", "birthdate IS NOT NULL")
# TODO-BEGIN: warn about (but keep) a death date before the birth date, as valid_lifespan
@dp.expect("valid_lifespan", "deathdate IS NULL OR deathdate >= birthdate")
# TODO-STUB
# TODO-END
def patients_silver():
    return spark.readStream.table(f"{BRONZE}.patients_bronze").select(
        F.col("Id").alias("patient_id"),
        patient_date("BIRTHDATE").alias("birthdate"),
        patient_date("DEATHDATE").alias("deathdate"),
        F.concat(F.col("FIRST"), F.lit(" "), F.col("LAST")).alias("full_name"),
        F.col("CITY").alias("city"),
        F.col("STATE").alias("state"),
        F.col("GENDER").alias("gender"),
        "ingestion_time",
        # Unlike ingestion_time, a file's modification time stays the same when a full refresh reads the file again, so
        # the change batch still comes after the base files.
        # TODO-BEGIN: file_time is when the record's file arrived in the landing volume: its modification time, from bronze's _metadata column
        F.col("_metadata.file_modification_time").alias("file_time"),
        # TODO-STUB
        # F.col("ingestion_time").alias("file_time"),
        # TODO-END
    )


# is_active is a BOOLEAN (no end date = still active); condition_status keeps the readable label.
# condition_category is the SNOMED CT semantic tag at the end of the description, e.g. "disorder",
# "finding", "situation", so clinical disorders can be told apart from social findings such as
# "Full-time employment (finding)".
@dp.table(
    name=f"{SILVER}.conditions_silver",
    table_properties={"quality": "silver"},
    schema="""
        patient_id STRING,
        encounter_id STRING,
        condition_code STRING,
        condition_description STRING,
        condition_category STRING,
        start_date DATE,
        end_date DATE,
        is_active BOOLEAN,
        condition_status STRING,
        ingestion_time TIMESTAMP
    """,
)
@dp.expect_or_drop("valid_patient_id", "patient_id IS NOT NULL")
@dp.expect_or_drop("valid_condition_description", "condition_description IS NOT NULL")
@dp.expect("valid_start_date", "start_date IS NOT NULL")
def conditions_silver():
    stop_date = blank_as_null("STOP")
    return spark.readStream.table(f"{BRONZE}.conditions_bronze").select(
        F.col("PATIENT").alias("patient_id"),
        F.col("ENCOUNTER").alias("encounter_id"),
        F.col("CODE").alias("condition_code"),
        F.col("DESCRIPTION").alias("condition_description"),
        F.nullif(F.regexp_extract("DESCRIPTION", r"[(]([^()]+)[)]$", 1), F.lit("")).alias("condition_category"),
        date_as(F.col("START"), "yyyy-MM-dd").alias("start_date"),
        date_as(stop_date, "yyyy-MM-dd").alias("end_date"),
        stop_date.isNull().alias("is_active"),
        F.when(stop_date.isNull(), "Active").otherwise("Resolved").alias("condition_status"),
        "ingestion_time",
    )


# The change batch (lab notebook Step 13) is copied to the landing volume after the base files, so its file_time is
# later than that of the base records it replaces, even after a full refresh.
# The schema is declared so the table has the SCD Type 2 columns (__START_AT, __END_AT) even before a flow fills
# it: gold reads __END_AT. Both are file times (file_time, the sequence_by column), so they have its type, TIMESTAMP.
dp.create_streaming_table(
    name=f"{SILVER}.patients_scd2",
    comment="SCD Type 2 history of patient records",
    table_properties={"quality": "silver"},
    schema="""
        patient_id STRING,
        birthdate DATE,
        deathdate DATE,
        full_name STRING,
        city STRING,
        state STRING,
        gender STRING,
        __START_AT TIMESTAMP,
        __END_AT TIMESTAMP
    """,
)

# Until the flow fills patients_scd2, it stays empty, and so does gold. The flow orders each patient's records by
# file_time and keeps neither time column (the history has __START_AT and __END_AT instead).
# TODO-BEGIN: keep every version of each patient: an AUTO CDC flow from patients_silver, keyed by patient_id, sequenced by file_time, as SCD Type 2
dp.create_auto_cdc_flow(
    target=f"{SILVER}.patients_scd2",
    source=f"{SILVER}.patients_silver",
    keys=["patient_id"],
    sequence_by="file_time",
    except_column_list=["ingestion_time", "file_time"],
    stored_as_scd_type=2,
)
# TODO-STUB
# # A stand-in for the flow, because a streaming table needs one to plan. It adds no rows: replace it.
# @dp.append_flow(target=f"{SILVER}.patients_scd2")
# def patients_scd2_stand_in():
#     return (
#         spark.readStream.table(f"{SILVER}.patients_silver")
#         .where(F.lit(False))
#         .drop("ingestion_time")
#         .withColumnRenamed("file_time", "__START_AT")
#         .withColumn("__END_AT", F.lit(None).cast("timestamp"))
#     )
# TODO-END
