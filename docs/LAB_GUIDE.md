# Patient Journey Lab: step-by-step guide

In this lab you build a complete data pipeline on Databricks, from raw files to a data quality report. It takes about **45 minutes**. You need nothing but a browser: no installs, no admin rights. Everything runs on **serverless** compute.

**What you will build**

**Raw CSV files → Bronze (as loaded) → Silver (typed, checked, with history) → Gold (analytics) → Data quality report**

The data is synthetic patient data (Synthea): 23,461 patients and 1.2 million medical conditions. It contains no real patient information.

**Your user prefix.** Many people may share your workspace or catalog, so everything you create starts with your **user prefix**: your email address made safe for object names. For *jane.doe@acme.com* it is **jane_doe_acme_com**. Your work never collides with anyone else's, and nobody else can see or change it.

| What | Its name (example: user prefix **jane_doe_acme_com**) |
|---|---|
| Your schemas (folders of tables) | jane_doe_acme_com_patient_journey_raw, …_bronze, …_silver, …_gold, …_logs |
| Your landing volume (source files) | jane_doe_acme_com_patient_journey_raw.landing |
| Your pipeline | jane_doe_acme_com_patient_journey_pipeline |
| Your job | jane_doe_acme_com_patient_journey_job |
| Your report notebook | jane_doe_acme_com_data_quality_report, in the folder jane_doe_acme_com_patient_journey_reports of your home folder |

## Before you start (5 minutes)

1. **Open your lab folder.** Sign in to the workspace, open **Workspace** in the left sidebar and click **Home**.
   - **On Vocareum**, the folder **databricks-workshop-patient-journey** is already there.
   - **In your own workspace**, fork the repository on GitHub, then click **Create → Git folder** and paste your fork's URL.
2. **Open the lab notebook:** in your lab folder, open **lab**, then **patient_journey_lab**.
3. **Connect to serverless compute:** at the top right of the notebook, click **Connect** and choose **Serverless**. Wait until it shows as connected (green dot).

Keep this guide open next to the workspace. Each step below matches a heading in the notebook ("Step 1", "Step 2", …).

**How to run a cell:** click inside the cell, then press **Shift + Enter** (or click the ▶ Run button at the cell's top left). Wait until it finishes (the spinner stops and the output appears) before running the next one. **Every cell is safe to run again.**

## Part 1 · Build your pipeline (15 minutes)

### Step 1 · Load the lab helpers

Run the **two** code cells under **Step 1**. The second one adds a **catalog** box at the top of the notebook, filled in for you: your own catalog if you have one, otherwise the workspace's current catalog. Change it only if your facilitator tells you to, then run the cell again.

**Expected output:** *Signed in as <your email>. Lab folder: … Catalog: …*

### Step 2 · See your names

Run the cell under **Step 2**.

**Expected output:** a yellow box with your user prefix in large letters and the names of everything you will create.

### Step 3 · Create your schemas and landing volume

Run the cell under **Step 3**.

**Expected output:** *Created:* followed by your five schemas and your landing volume, and five links. Click one link: it opens **Catalog Explorer** on your schema.

### Step 4 · Copy the sample data

Run the cell under **Step 4**. It takes about a minute.

**Expected output:** *16 file(s) copied, 0 already there*, followed by a table listing 8 patient files.

### Step 5 · Create your pipeline and job

Run the cell under **Step 5**.

**Expected output:** *Pipeline created: …_patient_journey_pipeline*, *Job created: …_patient_journey_job* and links. Open the **Pipeline code (in your lab folder)** link and read the three Python files. They *are* the pipeline:

- **01_bronze.py** reads the raw CSV files with Auto Loader into two bronze tables, exactly as they arrive.
- **02_silver.py** types and cleans the data, and checks it with **expectations** (data quality rules such as *valid_gender*): a warning (`expect`) counts the rows that fail, a drop (`expect_or_drop`) also leaves them out. **patients_scd2** keeps the history of every patient record (SCD Type 2).
- **03_gold.py** builds the analytics: current patients with their conditions, and active conditions by city.

**02_silver.py** and **03_gold.py** have exercises for you, each marked `# TODO:`; bronze is given. Replace the code under the hint with your own. The pipeline runs even before you do, so you can run the job first and fill them in afterwards: `lab.check()` in Step 7 tells you which table still needs work.

## Part 2 · Run it (5–10 minutes)

### Step 6 · Run the job

Run the cell under **Step 6**. The cell keeps printing progress until the job finishes, usually in **3 to 6 minutes**. If many people start at the same moment, the run may show **QUEUED** first; it starts automatically.

**While it runs:** open the **Pipeline** link from Step 5 (in a new tab). You see the pipeline graph: the boxes go from bronze to silver to gold as each table is built. Click a table in the graph to see its row counts and data quality results.

**Expected output:** the last line reads **Finished: SUCCESS**, with a link to the job run.

## Part 3 · Explore the results (15 minutes)

### Step 7 · Check each layer, then look at the results

Run the first cell under **Step 7**, `lab.check()`. It compares each layer's row counts with the completed pipeline's, and checks the silver exercises that leave the counts the same: its expectations, and that each patient version starts when its file arrived. It prints one line per layer: **OK**, or the layer's first problem, with a hint. For example: *silver: patients_silver has 23,461 rows, expected 23,453: is valid_gender dropping the patients that fail it (expect_or_drop)?*

Fill in that exercise, then run the job again and run `lab.check()` again, until every layer says **OK**. After you change a bronze or silver file, run the job with `lab.run_job(full_refresh=True)`: bronze and silver are **streaming tables**, and a normal run only reads new files, so it doesn't apply your fix to the rows already there. Gold tables (**materialized views**) are rebuilt on every run.

Then run the other two cells. The first shows how many rows each table has. When every layer is OK, you see:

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

### Step 8 · Read your data quality report

Run the cell under **Step 8**. The report appears in the notebook. It lists every table, how many rows were written and dropped, and every data quality rule.

**Look for:** once your *valid_gender* rule drops rows, *patients_silver* dropped **8 rows** (0.03%). Those 8 patients have gender **Male** or **Female** instead of **M** or **F**, so the **valid_gender** rule removed them. Every other rule shows 0 failures.

The cell also links to **Your report notebook**. It is the same report as a notebook: anyone you share it with can read it without running anything. The job refreshes it on every run.

### Explore in the Databricks UI

- **Catalog Explorer:** click **Catalog** in the left sidebar, then your lab catalog → **…_patient_journey_gold** → **active_conditions_summary**. The **Overview** tab shows its columns and description, and the **Lineage** tab shows which tables it is built from. (The **Sample data** tab needs a SQL warehouse, which this lab does not use. To browse rows, add a cell to your notebook with `display(spark.table(lab.t("gold", "active_conditions_summary")))` and run it.)
- **Pipeline:** on your pipeline's page, click **patients_silver** in the graph to see its data quality rules and how many rows each one passed or dropped.
- **Job:** on your job's page, open the latest run to see both tasks (the pipeline, then the report) and their durations.

## Part 4 · Track a change over time (10 minutes)

### Step 9 · Load a change batch

Four patients have moved to a new city. Run the cell under **Step 9**. It copies their new records into your landing volume, runs the job again (another 3 to 6 minutes), then shows their history.

**Expected output:** a table with **8 rows**: 4 patients, each with their **old** city (with a *valid_to* date, *is_current = false*) and their **new** city (*is_current = true*). Your pipeline kept both versions automatically; that is SCD Type 2. Your row counts now include them: patients_scd2 has 23,457 rows, 4 of them closed. The cell also runs `lab.check()` against the counts with the change batch. If `lab.check()` points at a bronze or silver table, fix it and run `lab.run_job(full_refresh=True)` as before: the history is ordered by when each file arrived in your landing volume, so a full refresh keeps it.

**Note:** your data quality report now describes this second run, which only processed the 4 new records.

## Part 5 · Clean up (only when your facilitator asks)

### Step 10 · Delete your lab objects

In the cell under **Step 10**, change `I_AM_SURE = False` to `I_AM_SURE = True`, then run it. It deletes **your** job, pipeline, schemas (with their tables and landing volume) and reports folder, and nobody else's. Your lab folder stays.

## Troubleshooting

| What you see | What to do |
|---|---|
| *NameError: name 'lab' is not defined* (or *'Lab'*) | Your session restarted. Run the two cells under Step 1 again, then Step 2, then continue. |
| *Run the 'See your names' cell (step 2) first* | Run the cell under Step 2, then continue. |
| No **Serverless** option under **Connect** | Pick the compute named **Serverless** (it may be at the top of the list). If none is available, ask your facilitator. |
| *PERMISSION_DENIED* when creating your schemas | Check the **catalog** box at the top of the notebook. If it is the one your facilitator gave you, ask them: your account may not be able to create schemas in it. |
| *No job yet: run the 'Create your pipeline and job' cell first* | Run the cell under Step 5, then continue. |
| Step 6 shows **QUEUED** or **PENDING** for a few minutes | Many people are running at once. Wait; it starts automatically. |
| *The job run did not succeed* (after *Finished: FAILED*, *CANCELED* or *SUCCESS_WITH_FAILURES*) | The message names the tasks that failed and ends with the job run link. Open it, click the red task, and read the error. Then run the same cell (Step 6 or Step 9) again. If it fails twice, ask your facilitator. |
| *No report yet: run the job first* | Finish Step 6 (Finished: SUCCESS), then run Step 8 again. |
| `lab.check()` says a table *doesn't exist yet* | Run the job (Step 6), then `lab.check()` again. |
| `lab.check()` still shows the same count after your fix | If the table is in bronze or silver, run `lab.run_job(full_refresh=True)`, then `lab.check()` again. This is safe after Step 9 too: the patient history is ordered by when each file arrived, so a full refresh keeps it. |
| Some tables show 0 written records in the report | Normal on a rerun: the pipeline only processes new files. |
| Cleanup says *Nothing deleted* | Set `I_AM_SURE = True` in that cell and run it again. |

## Questions

**Can other people see my work?** No. Your schemas, tables, pipeline and job belong to you.

**What is my user prefix?** Your email address in lowercase, with every character other than letters and digits replaced by `_`. Step 2 shows it.

**Can I run everything again?** Yes. Every cell is safe to run again, and the job only processes files it has not seen before.

**Is this real patient data?** No. It is synthetic data generated by Synthea; the people and records are fictional.
