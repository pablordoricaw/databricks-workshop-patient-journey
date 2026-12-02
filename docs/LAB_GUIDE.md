# Patient Journey Lab: step-by-step guide

> Participant guide. `lab/admin_setup.py` prints the two links to fill in (`<workspace-url>`, `<lab-notebook-url>`); convert with the google-docs `markdown_to_gdocs.py` and share it view-only.

In this lab you build a complete data pipeline on Databricks, from raw files to a data quality report. It takes about **45 minutes**. You need nothing but a browser: no installs, no admin rights. Everything runs on **serverless** compute.

**What you will build**

**Raw CSV files → Bronze (as loaded) → Silver (typed, checked, with history) → Gold (analytics) → Data quality report**

The data is synthetic patient data (Synthea): 23,461 patients and 1.2 million medical conditions. It contains no real patient information.

**Your lab name.** Up to 200 people share this workspace, so the lab gives you a random Indian city as your **lab name** (for example *Pune*, *Kochi*, or *Pune_2* once all 100 cities are taken). Everything you create starts with it, so your work never collides with anyone else's, and nobody else can see or change it.

| What | Its name (example: lab name **pune**) |
|---|---|
| Your schemas (folders of tables) | pune_raw, pune_bronze, pune_silver, pune_gold, pune_logs |
| Your landing volume (source files) | pune_raw.landing |
| Your code folder | pune_patient_journey (in your home folder) |
| Your pipeline | pune_patient_journey_pipeline |
| Your job | pune_patient_journey_job |
| Your report notebook | pune_data_quality_report |

## Before you start

1. Open the workspace and sign in with your lab credentials: [Lab workspace](<workspace-url>)
2. You will see an **empty home folder**. That is expected: the lab creates everything for you.
3. Keep this guide open next to the workspace.

**How to run a cell:** click inside the cell, then press **Shift + Enter** (or click the ▶ Run button at the cell's top left). Wait until it finishes (the spinner stops and the output appears) before running the next one. **Every cell is safe to run again.**

## Part 1 · Get your own copy of the lab notebook (5 minutes)

### Step 1 · Open the lab notebook

Open this link: [Patient journey lab notebook](<lab-notebook-url>)

This is the shared, **read-only** original. You cannot run it here: you need your own copy (next step).

### Step 2 · Clone it into your home folder

1. In the notebook's menu bar, open **File** and choose **Clone…**
2. Keep the name **patient_journey_lab**.
3. As the destination, choose your **home folder** (it shows your email address, under **Users**).
4. Click **Clone**. Your copy opens.

**Check:** the path at the top of the notebook now shows your own email address. From here on, always work in **your copy**. If you can't find it later, open **Workspace** in the left sidebar and click **Home**.

### Step 3 · Connect to serverless compute

At the top right of the notebook, click **Connect** and choose **Serverless**. Wait until it shows as connected (green dot).

## Part 2 · Build your pipeline (15 minutes)

Each step below matches a heading in the notebook ("Step 1", "Step 2", …). Run the code cell(s) under each heading.

### Step 4 · Notebook step 1: load the lab helpers

Run the **two** code cells under **Step 1 · Load the lab helpers**.

**Expected output:** *Signed in as <your email>. Helpers loaded.*

### Step 5 · Notebook step 2: get your lab name

Run the cell under **Step 2 · Get your lab name**.

**Expected output:** a yellow box with your lab name in large letters (for example **Pune (pune)**) and the list of names you will create. **Write your lab name down.** If you run this cell again, or after a restart, you get the same name back.

### Step 6 · Notebook step 3: create your schemas and landing volume

Run the cell under **Step 3**.

**Expected output:** *Created: pune_bronze, pune_silver, pune_gold, pune_logs, pune_raw.landing (volume)* and five links. Click one link: it opens **Catalog Explorer** on your schema. You will only see your own schemas (and the shared *lab_shared* schema).

### Step 7 · Notebook step 4: copy the sample data

Run the cell under **Step 4**. It takes about a minute.

**Expected output:** *16 file(s) copied, 0 already there*, followed by a table listing 8 patient files.

### Step 8 · Notebook step 5: copy the pipeline code

Run the cell under **Step 5**.

**Expected output:** the list of copied files and a **Your folder (code)** link. Open the link, then open the **transformations** folder and read the three SQL files. They *are* the pipeline:

- **01_bronze_load_tables.sql** reads the raw CSV files with Auto Loader into two bronze tables, exactly as they arrive.
- **02_silver_load_tables.sql** types and cleans the data, and checks it with **expectations** (data quality rules such as *valid_gender*). **patients_scd2** keeps the history of every patient record (SCD Type 2).
- **03_gold_load_tables.sql** builds the analytics: current patients with their conditions, and active conditions by city.

### Step 9 · Notebook step 6: create your pipeline and job

Run the cell under **Step 6**.

**Expected output:** *Pipeline created: pune_patient_journey_pipeline*, *Job created: pune_patient_journey_job* and links to both.

## Part 3 · Run it (5–10 minutes)

### Step 10 · Notebook step 7: run the job

Run the cell under **Step 7**. The cell keeps printing progress until the job finishes, usually in **3 to 6 minutes**. If many people start at the same moment, the run may show **QUEUED** first; it starts automatically.

**While it runs:** open the **Pipeline** link from Step 9 (in a new tab). You see the pipeline graph: the boxes go from bronze to silver to gold as each table is built. Click a table in the graph to see its row counts and data quality results.

**Expected output:** the last line reads **Finished: SUCCESS**, with a link to the job run.

## Part 4 · Explore the results (15 minutes)

### Step 11 · Notebook step 8: look at the results

Run the two cells under **Step 8**.

The first shows how many rows each table has. You should see:

| Table | Rows |
|---|---|
| patients_bronze | 23,461 |
| conditions_bronze | 1,222,410 |
| patients_silver | 23,453 |
| conditions_silver | 1,222,410 |
| patients_scd2 | 23,453 |
| patients_conditions | 1,221,626 |
| active_conditions_summary | 26,471 |

The second lists the most common active **clinical disorders** among living patients (for example *Essential hypertension* and *Anemia*). Try changing the SQL, for example the LIMIT or the category, and run it again.

### Step 12 · Notebook step 9: read your data quality report

Run the cell under **Step 9**. The report appears in the notebook. It lists every table, how many rows were written and dropped, and every data quality rule.

**Look for:** *patients_silver* dropped **8 rows** (0.03%). Those 8 patients have gender **Male** or **Female** instead of **M** or **F**, so the **valid_gender** rule removed them. Every other rule shows 0 failures.

The cell also links to **Your report notebook** (*pune_data_quality_report* in your *reports* folder). It is the same report as a notebook: anyone you share it with can read it without running anything. The job refreshes it on every run.

### Step 13 · Explore in the Databricks UI

- **Catalog Explorer:** click **Catalog** in the left sidebar, then **patient_journey_workshop** → **pune_gold** → **active_conditions_summary**. The **Overview** tab shows its columns and description, and the **Lineage** tab shows which tables it is built from. (The **Sample data** tab needs a SQL warehouse, which this lab does not use. To browse rows, add a cell to your notebook with `display(spark.table(lab.t("gold", "active_conditions_summary")))` and run it.)
- **Pipeline:** on your pipeline's page, click **patients_silver** in the graph to see its data quality rules and how many rows each one passed or dropped.
- **Job:** on your job's page, open the latest run to see both tasks (the pipeline, then the report) and their durations.

## Part 5 · Track a change over time (10 minutes)

### Step 14 · Notebook step 10: load a change batch

Four patients have moved to a new city. Run the cell under **Step 10**. It copies their new records into your landing volume, runs the job again (another 3 to 6 minutes), then shows their history.

**Expected output:** a table with **8 rows**: 4 patients, each with their **old** city (with a *valid_to* date, *is_current = false*) and their **new** city (*is_current = true*). Your pipeline kept both versions automatically; that is SCD Type 2. Your row counts now include them: patients_scd2 has 23,457 rows, 4 of them closed.

**Note:** your data quality report now describes this second run, which only processed the 4 new records.

## Part 6 · Clean up (only when your instructor asks)

### Step 15 · Notebook step 11: delete your lab

In the cell under **Step 11**, change `I_AM_SURE = False` to `I_AM_SURE = True`, then run it. It deletes **your** job, pipeline, tables, schemas and code folder (nobody else's). Your copy of the lab notebook stays; delete it from your home folder if you like.

## Troubleshooting

| What you see | What to do |
|---|---|
| You can't run cells, or the notebook says it is read-only | You are in the shared original. Clone it (Step 2) and work in your copy. |
| *NameError: name 'lab' is not defined* (or *'Lab'*) | Your session restarted. Run the two cells under notebook Step 1 again, then continue. You keep your lab name. |
| *Run the 'Get your lab name' cell first* | Run the cell under notebook Step 2, then continue. |
| No **Serverless** option under **Connect** | Pick the compute named **Serverless** (it may be at the top of the list). If none is available, ask your instructor. |
| *PERMISSION_DENIED* or *Could not create your first schema* | Ask your instructor: your account may not be set up for the lab catalog yet. |
| Step 7 shows **QUEUED** or **PENDING** for a few minutes | Many people are running at once. Wait; it starts automatically. |
| *Finished: FAILED* | Open the job run link, click the red task, and read the error. Then run the Step 7 cell again. If it fails twice, ask your instructor. |
| *No report yet: run the job first* | Finish Step 7 (Finished: SUCCESS), then run Step 9 again. |
| Some tables show 0 written records in the report | Normal on a rerun: the pipeline only processes new files. |
| Cleanup says *Nothing deleted* | Set `I_AM_SURE = True` in that cell and run it again. |

## Questions

**Can other people see my work?** No. Your schemas, tables, pipeline and job belong to you. Others only see the shared, read-only lab materials.

**I forgot my lab name.** Run the cell under notebook Step 2 again: it shows the same name.

**Can I run everything again?** Yes. Every cell is safe to run again, and the job only processes files it has not seen before.

**Is this real patient data?** No. It is synthetic data generated by Synthea; the people and records are fictional.
