# Gold: current patient records (open SCD2 rows) joined to their conditions.
# Age is computed at every refresh, as of the death date for deceased patients.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER = spark.conf.get("silver_schema")
GOLD = spark.conf.get("gold_schema")


def current_patients():
    """The current version of every patient: the SCD2 rows that have not been replaced."""
    return spark.read.table(f"{SILVER}.patients_scd2").where(F.col("__END_AT").isNull())


def age_on(day):
    """Whole years from the birthdate to the given day."""
    return F.floor(F.months_between(day, F.col("birthdate")) / 12)


@dp.materialized_view(
    name=f"{GOLD}.patients_conditions",
    comment="Current patient records with their medical conditions",
    table_properties={"quality": "gold"},
)
def patients_conditions():
    conditions = spark.read.table(f"{SILVER}.conditions_silver")
    return current_patients().join(conditions, "patient_id").select(
        "patient_id",
        "full_name",
        "gender",
        age_on(F.coalesce(F.col("deathdate"), F.current_date())).cast("int").alias("age"),
        F.col("deathdate").isNotNull().alias("is_deceased"),
        "city",
        "state",
        "condition_code",
        "condition_description",
        "condition_category",
        "is_active",
        "condition_status",
        "start_date",
        "end_date",
    )


# Active conditions among living patients, by city. Each patient counts once per condition and city,
# so a patient with several open rows for the same condition does not skew the count or the average age.
@dp.materialized_view(
    name=f"{GOLD}.active_conditions_summary",
    comment="Active medical conditions among living patients, by city, with patient count and average age",
    table_properties={"quality": "gold"},
)
def active_conditions_summary():
    conditions = spark.read.table(f"{SILVER}.conditions_silver")
    patients = current_patients()
    # TODO-BEGIN: keep only the active conditions (is_active, a BOOLEAN) and the living patients (no deathdate)
    active = conditions.where("is_active")
    living = patients.where(F.col("deathdate").isNull())
    # TODO-STUB
    # active = conditions
    # living = patients
    # TODO-END
    return (
        active.join(living, "patient_id")
        .select(
            "condition_description",
            "condition_category",
            "city",
            "patient_id",
            age_on(F.current_date()).alias("age"),
        )
        # TODO-BEGIN: one row per condition and city, with patient_count (each patient once) and avg_patient_age (1 decimal)
        .distinct()
        .groupBy("condition_description", "condition_category", "city")
        .agg(
            F.count("*").alias("patient_count"),
            F.round(F.avg("age"), 1).alias("avg_patient_age"),
        )
        # TODO-STUB
        # .select(  # stand-ins with the right names and types, so Step 11 runs: replace them
        #     "condition_description",
        #     "condition_category",
        #     "city",
        #     F.lit(1).cast("bigint").alias("patient_count"),
        #     F.col("age").cast("double").alias("avg_patient_age"),
        # )
        # TODO-END
    )
