# Bronze: raw patient and condition files from the landing volume, every column read as a
# string (no type inference), plus ingestion time and file metadata.
# The landing path and schema names come from the pipeline configuration, which you set in the
# pipeline definition (lab notebook, Step 5).

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")
BRONZE = spark.conf.get("bronze_schema")


def raw_csv(folder):
    """Stream the CSV files in one landing folder with Auto Loader. CSV columns stay strings; columns
    that don't fit the header go to _rescued_data."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        # Bronze keeps the files as they are: every column a string, because Auto Loader doesn't infer the column types.
        # The change batch writes its dates differently (M/d/yy), and silver parses both. Silver declares the types it
        # wants (an inferred CODE, a number, wouldn't fit conditions_silver's condition_code STRING).
        .option("cloudFiles.inferColumnTypes", "false")
        .load(f"{LANDING_PATH}/{folder}")
        # "*" leaves out the hidden _metadata column (the file's path, name, size and modification time), so it is
        # named. Silver reads the modification time from it to order the patient history.
        .select("*", F.current_timestamp().alias("ingestion_time"), "_metadata")
    )


@dp.table(
    name=f"{BRONZE}.patients_bronze",
    comment="Raw patient records (Synthea synthetic EHR extract)",
    table_properties={"quality": "bronze"},
)
def patients_bronze():
    return raw_csv("patients")


@dp.table(
    name=f"{BRONZE}.conditions_bronze",
    comment="Raw condition records (Synthea synthetic EHR extract)",
    table_properties={"quality": "bronze"},
)
def conditions_bronze():
    return raw_csv("conditions")
