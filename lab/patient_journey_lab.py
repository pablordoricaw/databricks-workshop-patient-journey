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
# MAGIC - Everything you create starts with your **user prefix** (your email made safe for object names,
# MAGIC   e.g. `jane_doe_acme_com`), so you never collide with the other participants.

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
# MAGIC Shows your user prefix and the names of everything you will create.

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
# MAGIC ## Step 4 · Copy the sample data into your volume
# MAGIC Copies 8 patient files and 8 condition files (gzip CSV) from the `data` folder of your lab folder into
# MAGIC your landing volume. Takes about a minute.

# COMMAND ----------

lab.copy_sample_data()
display(dbutils.fs.ls(f"{lab.n['landing']}/patients"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Create your pipeline and job
# MAGIC - **Pipeline** `<user prefix>_patient_journey_pipeline`: a Lakeflow Spark Declarative Pipeline on
# MAGIC   serverless compute that runs the Python files in `src/pipeline/transformations` of your lab folder.
# MAGIC - **Job** `<user prefix>_patient_journey_job`: runs the pipeline, then the data quality report.

# COMMAND ----------

created = lab.create_pipeline_and_job()
displayHTML(Lab.links_html({k: v for k, v in created.items() if k not in ("pipeline_id", "job_id")}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 · Run the job
# MAGIC Starts your job and waits for it (usually 3 to 6 minutes; longer if many people start at once, runs
# MAGIC queue automatically). While it runs, open the **Pipeline** link from Step 5 to watch the graph fill in.

# COMMAND ----------

run = lab.run_job()
displayHTML(Lab.links_html({"This job run": run["url"]}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 · Check each layer, then look at the results
# MAGIC `lab.check()` compares each layer's row counts with those of the completed pipeline, and checks the exercises
# MAGIC a row count can't see: silver's expectations and when each patient version starts. It names the first
# MAGIC problem, with a hint. Fill in the exercises (the `# TODO` comments in `src/pipeline/transformations`) until
# MAGIC every layer says OK. After you change a bronze or silver table (a streaming table), run
# MAGIC `lab.run_job(full_refresh=True)`: a normal run only reads new files. Then run `lab.check()` again.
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
# MAGIC ## Step 8 · Read your data quality report
# MAGIC The job wrote the report twice: as an HTML file in your volume (shown below) and as a notebook in
# MAGIC `<user prefix>_patient_journey_reports` in your home folder (link below). Once your `valid_gender` rule drops rows, expect
# MAGIC **8 dropped rows** on `patients_silver`: those patients have gender `Male`/`Female` instead of `M`/`F`.

# COMMAND ----------

displayHTML(lab.report_html())
displayHTML(Lab.links_html({"Your report notebook": lab.report_notebook_link() or "(not published yet)"}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9 · Load a change batch and see the patient history (SCD Type 2)
# MAGIC Four patients moved to a new city. This adds their new records to your volume and runs the job again.
# MAGIC The pipeline keeps **both** versions: the old row gets an end date, the new row is current.

# COMMAND ----------

lab.load_change_batch()
lab.run_job()
lab.check()
display(lab.patient_history())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10 · (Optional) Clean up
# MAGIC Only when your facilitator asks. Deletes **your** job, pipeline, tables, schemas and report folder, and
# MAGIC nobody else's. Your lab folder stays. Change `I_AM_SURE` to `True`, then run the cell. Running it again is safe.

# COMMAND ----------

I_AM_SURE = False
lab.cleanup(confirm=I_AM_SURE)
