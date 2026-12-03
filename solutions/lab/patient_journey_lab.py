# Databricks notebook source
# MAGIC %md
# MAGIC # Patient journey lab
# MAGIC
# MAGIC You will build a complete data pipeline on Databricks, from raw files to a data quality report:
# MAGIC
# MAGIC **raw CSV files → bronze (as loaded) → silver (typed, validated, with history) → gold (analytics) → report**
# MAGIC
# MAGIC The data is synthetic (Synthea): 23,461 patients and 1.2 million conditions. No real patient information.
# MAGIC
# MAGIC The lab has three parts:
# MAGIC 1. **This notebook:** set up, then write your pipeline and job definitions (Steps 1 to 6).
# MAGIC 2. **The pipeline editor:** write the pipeline code, bronze, then silver, then gold (Steps 7 to 9).
# MAGIC 3. **This notebook again:** run the job, check your work, read the results and the report, and load a change
# MAGIC    batch (Steps 10 to 14).
# MAGIC
# MAGIC **How to use this notebook**
# MAGIC - Run the cells **one at a time, top to bottom** (click a cell, then press **Shift + Enter**).
# MAGIC - Wait for a cell to finish (the spinner stops) before running the next one.
# MAGIC - Every cell is safe to run again. If your session restarts, run Step 1 again and carry on.
# MAGIC - Everything you create starts with your **user prefix** (your email made safe for object names,
# MAGIC   e.g. `jane_doe_acme_com`), so you never collide with the other participants.
# MAGIC - Your exercises are marked `# TODO:`. Replace the code under each one with your own.

# COMMAND ----------

# MAGIC %md
# MAGIC # Part 1 · Set up, and define your pipeline and job

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 · Load the lab helpers
# MAGIC Loads the helper functions from this folder. Run the next **two** cells. The second one adds a
# MAGIC **catalog** box at the top of the notebook: it is filled in for you (your own catalog if you have one,
# MAGIC otherwise the workspace's current catalog). Change it only if your facilitator tells you to, then run
# MAGIC the cell again.

# COMMAND ----------

# MAGIC %run ./lab_helpers

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
dbutils.widgets.text("catalog", default_catalog(w, spark.catalog.currentCatalog()), "Lab catalog")
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
lab = Lab(w, catalog=dbutils.widgets.get("catalog"), lab_folder=lab_folder_from(notebook_path), spark=spark)
print(f"Signed in as {lab.me}. Lab folder: {lab.lab_folder}. Catalog: {lab.catalog}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · See your names
# MAGIC Shows your user prefix and the names of everything you will create. In the cells below, `lab.n` holds these
# MAGIC names, for example `lab.n["landing"]` for your landing volume.

# COMMAND ----------

lab.start()
displayHTML(lab.banner())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · Create your schemas and landing volume
# MAGIC A **schema** is a folder of tables in Unity Catalog. You get five, one per layer, all starting with
# MAGIC `<user prefix>_patient_journey_`, plus a **volume** (`<user prefix>_patient_journey_raw.landing`) that
# MAGIC holds the source files.

# COMMAND ----------

storage = lab.create_storage()
displayHTML(Lab.links_html({f"{layer}: {name}": url for layer, name, url in storage}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Land the data in your volume
# MAGIC Lands 8 patient files and 8 condition files (gzip CSV) from the `data` folder of your lab folder in
# MAGIC your landing volume. Takes about a minute.

# COMMAND ----------

lab.land_data()
display(dbutils.fs.ls(f"{lab.n['landing']}/patients"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Define your pipeline
# MAGIC Your **pipeline** is a Lakeflow Spark Declarative Pipeline on serverless compute. Its definition says which
# MAGIC code it runs (the Python files in `lab/pipeline/transformations` of your lab folder), and the values that code
# MAGIC reads with `spark.conf.get`: where your files land and the names of your schemas.
# MAGIC
# MAGIC Fill in the two exercises, then run the cell. It checks your definition before it creates (or updates) your
# MAGIC pipeline: if something is missing, it says what to fix. Fix it and run the cell again.

# COMMAND ----------

pipeline = {
    "name": lab.n["pipeline"],
    "catalog": lab.catalog,
    "schema": lab.n["bronze"],  # the default schema: the code names a schema for every table
    "serverless": True,
    "channel": "CURRENT",
    "continuous": False,  # triggered: each update reads the new files, then stops
    "development": False,
    "root_path": f"{lab.lab_folder}/lab/pipeline",  # the folder the pipeline editor shows
    # TODO-BEGIN: the code the pipeline runs: a glob that includes every file in lab/pipeline/transformations of your lab folder (lab.lab_folder)
    "libraries": [{"glob": {"include": f"{lab.lab_folder}/lab/pipeline/transformations/**"}}],
    # TODO-STUB
    # "libraries": [],
    # TODO-END
    # TODO-BEGIN: the values the code reads with spark.conf.get: landing_path (your landing volume), bronze_schema, silver_schema and gold_schema
    "configuration": {
        "landing_path": lab.n["landing"],
        "bronze_schema": lab.n["bronze"],
        "silver_schema": lab.n["silver"],
        "gold_schema": lab.n["gold"],
    },
    # TODO-STUB
    # "configuration": {},
    # TODO-END
    "event_log": {"catalog": lab.catalog, "schema": lab.n["logs"], "name": lab.n["event_log_name"]},  # the report reads it
    "tags": lab_tags(lab.n["prefix"]),  # the cleanup in Step 14 finds your pipeline by its tags
}
pipeline_id = lab.create_pipeline(pipeline)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 · Define your job
# MAGIC Your **job** runs two tasks: first your pipeline, then the data quality report, which describes the pipeline's
# MAGIC last update. The report must run even when the pipeline fails: that is when you need it most.
# MAGIC
# MAGIC Fill in the two exercises, then run the cell. Like Step 5, it checks your definition first.
# MAGIC
# MAGIC **Checkpoint 1.** When this cell shows your links, wait for your facilitator before Part 2.

# COMMAND ----------

job = {
    "name": lab.n["job"],
    "max_concurrent_runs": 1,
    "queue": {"enabled": True},  # when many people run at once, a run waits for its turn instead of failing
    "performance_target": "PERFORMANCE_OPTIMIZED",
    "tags": lab_tags(lab.n["prefix"]),  # the cleanup finds your job by its tags
    "tasks": [
        # TODO-BEGIN: task 1, "patient_journey_tracking_pipeline": run your pipeline (a pipeline_task with your pipeline_id)
        {"task_key": "patient_journey_tracking_pipeline", "pipeline_task": {"pipeline_id": pipeline_id}},
        # TODO-STUB
        # TODO-END
        {
            "task_key": "data_quality_report",
            # TODO-BEGIN: run after task 1, even if the pipeline failed (depends_on and run_if)
            "depends_on": [{"task_key": "patient_journey_tracking_pipeline"}],
            "run_if": "ALL_DONE",
            # TODO-STUB
            # TODO-END
            "notebook_task": {
                "notebook_path": f"{lab.lab_folder}/lab/data_quality_report/data_quality_report",
                "source": "WORKSPACE",
                "base_parameters": lab.report_parameters(),  # your event log, and where to write the report
            },
        },
    ],
}
lab.create_job(job)
displayHTML(Lab.links_html(lab.links()))

# COMMAND ----------

# MAGIC %md
# MAGIC # Part 2 · Write the pipeline, in the pipeline editor
# MAGIC Open the **Pipeline** link from Step 6 and click **Edit pipeline**. Your pipeline opens in the pipeline editor,
# MAGIC with its three files on the left. The participant guide (`docs/LAB_GUIDE.md`) walks you through each one.
# MAGIC
# MAGIC - **Step 7 · Bronze.** Open `01_bronze.py` and read it: bronze is given. Click **Run file**.
# MAGIC   **Checkpoint 2.**
# MAGIC - **Step 8 · Silver.** In `02_silver.py`, fill in the `# TODO:` exercises, then click **Run file**.
# MAGIC   **Checkpoint 3.**
# MAGIC - **Step 9 · Gold.** In `03_gold.py`, fill in the exercises, click **Run file**, then **Run pipeline**.
# MAGIC   **Checkpoint 4.**
# MAGIC
# MAGIC If you change a bronze or silver file after its tables were built, use **Run file with full table refresh**:
# MAGIC those are streaming tables, and a normal run only reads new files. Then come back here for Part 3.

# COMMAND ----------

# MAGIC %md
# MAGIC # Part 3 · Run the job and explore the results

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10 · Run the job
# MAGIC Starts your job and waits for it (usually 3 to 6 minutes; longer if many people start at once, runs
# MAGIC queue automatically): your pipeline, then the data quality report.

# COMMAND ----------

run = lab.run_job()
displayHTML(Lab.links_html({"This job run": run["url"]}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 11 · Check each layer, then look at the results
# MAGIC `lab.check()` compares each layer's row counts with those of the completed pipeline, and checks the exercises
# MAGIC a row count can't see: silver's expectations and when each patient version starts. It names the first
# MAGIC problem, with a hint. Fix it in the pipeline editor, run the job again, and run `lab.check()` again until every
# MAGIC layer says OK. After you change a bronze or silver table (a streaming table), run
# MAGIC `lab.run_job(full_refresh=True)`: a normal run only reads new files.
# MAGIC
# MAGIC Below it: row counts per table, then the most common active **clinical disorders** (the SNOMED category
# MAGIC `disorder`) among living patients. Edit the SQL and run it again to explore.

# COMMAND ----------

lab.check()

# COMMAND ----------

display(lab.layer_counts())

# COMMAND ----------

display(spark.sql(f"""
    SELECT condition_description, SUM(patient_count) AS patients,
           ROUND(SUM(avg_patient_age * patient_count) / SUM(patient_count), 1) AS avg_age  -- each city weighted by its patient count
    FROM {lab.t('gold', 'active_conditions_summary')}
    WHERE condition_category = 'disorder'
    GROUP BY condition_description
    ORDER BY patients DESC
    LIMIT 15
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 12 · Read your data quality report
# MAGIC The job wrote the report twice: as an HTML file in your volume (shown below) and as a Markdown file,
# MAGIC `out/reports/DATA_QUALITY_REPORT.md` in your lab folder (link below). Once your `valid_gender` rule drops rows, expect
# MAGIC **8 dropped rows** on `patients_silver`: those patients have gender `Male`/`Female` instead of `M`/`F`.

# COMMAND ----------

displayHTML(lab.report_html())
report_link = lab.report_markdown_link()
displayHTML(Lab.links_html({"Your data quality report (Markdown)": report_link}) if report_link else "<p>No Markdown report yet: run the job first (Step 10).</p>")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 13 · Load a change batch and see the patient history (SCD Type 2)
# MAGIC Four patients moved to a new city. This adds their new records to your volume and runs the job again.
# MAGIC The pipeline keeps **both** versions: the old row gets an end date, the new row is current.

# COMMAND ----------

lab.load_change_batch()
lab.run_job()
lab.check()
display(lab.patient_history())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 14 · (Optional) Clean up
# MAGIC Only when your facilitator asks. Deletes **your** job, pipeline, tables, schemas and the reports in `out/reports`,
# MAGIC and nobody else's. The rest of your lab folder stays. Change `I_AM_SURE` to `True`, then run the cell. Running it
# MAGIC again is safe.

# COMMAND ----------

I_AM_SURE = False
lab.cleanup(confirm=I_AM_SURE)
