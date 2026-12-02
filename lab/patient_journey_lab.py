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
# MAGIC **How to use this notebook**
# MAGIC - Run the cells **one at a time, top to bottom** (click a cell, then press **Shift + Enter**).
# MAGIC - Wait for a cell to finish (the spinner stops) before running the next one.
# MAGIC - Every cell is safe to run again. If your session restarts, run Step 1 again and carry on.
# MAGIC - You get your own **lab name** (an Indian city). Everything you create starts with it, so you never
# MAGIC   collide with the other participants.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 · Load the lab helpers
# MAGIC Loads a few helper functions shared by everyone (read-only). Run the next **two** cells.

# COMMAND ----------

# MAGIC %run __LAB_HOME__/lab_helpers

# COMMAND ----------

from databricks.sdk import WorkspaceClient

lab = Lab(WorkspaceClient(), catalog="__CATALOG__", lab_home="__LAB_HOME__", spark=spark)
print(f"Signed in as {lab.me}. Helpers loaded.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · Get your lab name
# MAGIC Picks a random city that nobody has taken yet and reserves it for you. If you already have one
# MAGIC (for example after a restart), you get the same name back. **Note your lab name.**

# COMMAND ----------

lab.start()
displayHTML(lab.banner())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · Create your schemas and landing volume
# MAGIC A **schema** is a folder of tables in Unity Catalog. You get five, one per layer, all starting with your
# MAGIC lab name, plus a **volume** (`<lab name>_raw.landing`) that holds the source files.

# COMMAND ----------

storage = lab.create_storage()
displayHTML(Lab.links_html({f"{layer}: {name}": url for layer, name, url in storage}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Copy the sample data into your volume
# MAGIC Copies 8 patient files and 8 condition files (gzip CSV) from the shared, read-only sample data into your
# MAGIC own landing volume. Takes about a minute.

# COMMAND ----------

lab.copy_sample_data()
display(dbutils.fs.ls(f"{lab.n['landing']}/patients"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Copy the pipeline code into your folder
# MAGIC Copies the pipeline SQL (`transformations/01_bronze…`, `02_silver…`, `03_gold…`) and the data quality
# MAGIC report notebook into your own folder, `<lab name>_patient_journey`. Open the SQL files afterwards: they
# MAGIC are the pipeline.

# COMMAND ----------

for path in lab.copy_code():
    print(path)
displayHTML(Lab.links_html(lab.links()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 · Create your pipeline and job
# MAGIC - **Pipeline** `<lab name>_patient_journey_pipeline`: a Lakeflow Spark Declarative Pipeline on serverless
# MAGIC   compute that runs your SQL files.
# MAGIC - **Job** `<lab name>_patient_journey_job`: runs the pipeline, then the data quality report.

# COMMAND ----------

created = lab.create_pipeline_and_job()
displayHTML(Lab.links_html({k: v for k, v in created.items() if k not in ("pipeline_id", "job_id")}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 · Run the job
# MAGIC Starts your job and waits for it (usually 3 to 6 minutes; longer if many people start at once, runs
# MAGIC queue automatically). While it runs, open the **Pipeline** link from Step 6 to watch the graph fill in.

# COMMAND ----------

run = lab.run_job()
displayHTML(Lab.links_html({"This job run": run["url"]}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8 · Look at the results
# MAGIC Row counts per table, then the most common active **clinical disorders** (the SNOMED category
# MAGIC `disorder`) among living patients. Edit the SQL and run it again to explore.

# COMMAND ----------

display(lab.layer_counts())

# COMMAND ----------

display(spark.sql(f"""
    SELECT condition_description, SUM(patient_count) AS patients, ROUND(AVG(avg_patient_age), 1) AS avg_age
    FROM {lab.t('gold', 'active_conditions_summary')}
    WHERE condition_category = 'disorder'
    GROUP BY condition_description
    ORDER BY patients DESC
    LIMIT 15
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9 · Read your data quality report
# MAGIC The job wrote the report twice: as an HTML file in your volume (shown below) and as a notebook in
# MAGIC `<lab name>_patient_journey/reports` (link below). Expect **8 dropped rows** on `patients_silver`: those
# MAGIC patients have gender `Male`/`Female` instead of `M`/`F`, and the `valid_gender` rule drops them.

# COMMAND ----------

displayHTML(lab.report_html())
displayHTML(Lab.links_html({"Your report notebook": lab.report_notebook_link() or "(not published yet)"}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10 · Load a change batch and see the patient history (SCD Type 2)
# MAGIC Four patients moved to a new city. This adds their new records to your volume and runs the job again.
# MAGIC The pipeline keeps **both** versions: the old row gets an end date, the new row is current.

# COMMAND ----------

lab.load_change_batch()
lab.run_job()
display(lab.patient_history())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 11 · (Optional) Clean up
# MAGIC Only when your instructor asks. Deletes **your** job, pipeline, tables, schemas and folder. Change
# MAGIC `I_AM_SURE` to `True`, then run the cell.

# COMMAND ----------

I_AM_SURE = False
lab.cleanup(confirm=I_AM_SURE)
