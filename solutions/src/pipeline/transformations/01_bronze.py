# Bronze: raw patient and condition files from the landing volume, every column read as a
# string (no type inference), plus ingestion time and file metadata.
# The landing path and schema names come from the pipeline configuration
# (Lab.pipeline_spec in lab/lab_helpers.py).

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
        # Bronze keeps the files as they are. The change batch writes its dates differently (M/d/yy), and silver parses both.
        # TODO-BEGIN: keep every column a string: tell Auto Loader not to infer the column types
        .option("cloudFiles.inferColumnTypes", "false")
        # TODO-STUB
        # TODO-END
        .load(f"{LANDING_PATH}/{folder}")
        # TODO-BEGIN: also keep the file metadata, the hidden _metadata column ("*" leaves hidden columns out)
        .select("*", F.current_timestamp().alias("ingestion_time"), "_metadata")
        # TODO-STUB
        # .select("*", F.current_timestamp().alias("ingestion_time"))
        # TODO-END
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
