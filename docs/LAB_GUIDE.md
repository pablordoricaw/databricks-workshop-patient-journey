# Patient Journey Lab: step-by-step guide

In this lab you build a complete data pipeline on Databricks, from raw files to a data quality report. You need nothing but a browser: no installs, no admin rights. Everything runs on **serverless** compute.

The data is [Synthea](https://synthetichealth.github.io/synthea/) synthetic EHR data (Massachusetts): 23,461 patients and 1.22 M conditions. No real patient information is involved.

## Workshop Dataflow

```mermaid
flowchart LR
    files["Patient and condition<br/>CSV files"] --> landing[("Landing volume<br/>(Unity Catalog)")]
    landing --> bronze["Bronze<br/>raw strings + _metadata"]
    bronze --> silver["Silver<br/>typed, validated,<br/>SCD Type 2 history"]
    silver --> gold["Gold<br/>patients × conditions,<br/>active conditions by city"]
    gold -.-> events[("Pipeline<br/>event log")]
    events --> report["Data quality report<br/>HTML + notebook"]
```

## Table of Contents

- [Before you start](#before-you-start)
  - [Open the lab notebook](#open-the-lab-notebook)
  - [Your exercises](#your-exercises)
  - [How to run a cell](#how-to-run-a-cell)
  - [How the checks work](#how-the-checks-work)
- [Part 1 · Set up, and define your pipeline and job (notebook)](#part-1--set-up-and-define-your-pipeline-and-job-notebook)
  - [Step 1 · Load the lab helpers](#step-1--load-the-lab-helpers)
  - [Step 2 · See your names](#step-2--see-your-names)
  - [Step 3 · Create your schemas and landing volume](#step-3--create-your-schemas-and-landing-volume)
  - [Step 4 · Land the data](#step-4--land-the-data)
  - [Step 5 · Define your pipeline](#step-5--define-your-pipeline)
  - [Step 6 · Define your job](#step-6--define-your-job)
  - [Part 1 recap](#part-1-recap)
- [Part 2 · Write the pipeline, in the pipeline editor](#part-2--write-the-pipeline-in-the-pipeline-editor)
  - [Step 7 · Bronze](#step-7--bronze)
  - [Step 8 · Silver](#step-8--silver)
  - [Step 9 · Gold](#step-9--gold)
  - [Part 2 recap](#part-2-recap)
- [Part 3 · Run the job and explore the results (notebook)](#part-3--run-the-job-and-explore-the-results-notebook)
  - [Step 10 · Run the job](#step-10--run-the-job)
  - [Step 11 · Check each layer, then look at the results](#step-11--check-each-layer-then-look-at-the-results)
  - [Step 12 · Read your data quality report](#step-12--read-your-data-quality-report)
  - [Explore in the Databricks UI](#explore-in-the-databricks-ui)
  - [Step 13 · Load a change batch and see the patient history](#step-13--load-a-change-batch-and-see-the-patient-history)
  - [Step 14 · Clean up (only when your facilitator asks)](#step-14--clean-up-only-when-your-facilitator-asks)
  - [Part 3 recap](#part-3-recap)
- [Troubleshooting](#troubleshooting)
- [Questions](#questions)

## Before you start

### Open the lab notebook

1. **Open your lab folder.** Sign in to the workspace, open **Workspace** in the left sidebar and click **Home**. On Vocareum, the folder **databricks-workshop-patient-journey** is already there. In your own workspace, if you haven't brought in the lab files yet, follow [Get the workshop into your workspace](../README.md#get-the-workshop-into-your-workspace) in the README first.
2. **Open the lab notebook:** in your lab folder, open **lab**, then **patient_journey_lab**.
3. **Connect to serverless compute:** at the top right of the notebook, click **Connect** and choose **Serverless**. Wait until it shows as connected (green dot).

Keep this guide open next to the workspace.

### Your exercises

Each step below matches a heading in the notebook ("Step 1", "Step 2", …). Your exercises are marked `# TODO:` in the code: replace the code under each hint with your own.

### How to run a cell

Click inside the cell, then press **Shift + Enter** (or click the ▶ Run button at the cell's top left). Wait until it finishes (the spinner stops and the output appears) before running the next one. **Every cell is safe to run again.**

### How the checks work

The lab checks the **state you built**, the definitions you wrote and the tables they produce, never _how_ you wrote your code. There are three checks, all in the lab notebook:

- **Step 5 and Step 6** check your pipeline and job definitions before they create anything. If something is missing, they create nothing and list what to fix.
- **Step 11** runs `lab.check()` after the job has run. It compares each layer's row counts with the completed pipeline's, and checks the silver exercises that leave the counts the same: the expectations, and that each patient version starts when its file arrived. It prints one line per layer:

  ```python
  lab.check()
  # bronze: OK
  # silver: patients_silver has 23,461 rows, expected 23,453: is valid_gender dropping the patients that fail it (expect_or_drop)?
  # gold: not checked until silver is right
  ```

- **Step 13** runs `lab.check()` again against the counts with the change batch loaded.

Fix the exercise it points at, run the job again (with `lab.run_job(full_refresh=True)` after a change to a bronze or silver file), and run `lab.check()` again. **When every layer says OK, you passed.**

## Part 1 · Set up, and define your pipeline and job (notebook)

In this part you create your own schemas, landing volume, pipeline and job. The job runs two tasks, one after the other:

```
<prefix>_patient_journey_job

┌────────────────────────────────────────────┐                     ┌────────────────────────────────┐
│ Task 1 · patient_journey_tracking_pipeline │   run_if: ALL_DONE  │ Task 2 · data_quality_report   │
│ pipeline task: runs your pipeline,         │────────────────────▶│ notebook task: reads the       │
│ bronze → silver → gold                     │   (even if the      │ pipeline's event log and       │
│                                            │  pipeline failed)   │ writes your Markdown report    │
└────────────────────────────────────────────┘                     └────────────────────────────────┘
```

You define the pipeline in Step 5 and the job in Step 6. In Part 2 you write the code the pipeline runs.

> [!NOTE]
> **Your Assets**
> Many people may share your workspace or catalog, so everything you create starts with your **user prefix**: your email address made safe for object names.
>
> For example, for _<jane.doe@acme.com>_ the prefix is **jane_doe_acme_com**. Your work never collides with anyone else's.
>
> | What                               | Its name (example: user prefix **jane_doe_acme_com**)                                                              |
> | ---------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
> | Your schemas (folders of tables)   | jane_doe_acme_com_patient_journey_raw, …_bronze, …_silver, …_gold, …_logs                                          |
> | Your landing volume (source files) | jane_doe_acme_com_patient_journey_raw.landing                                                                      |
> | Your pipeline                      | jane_doe_acme_com_patient_journey_pipeline                                                                         |
> | Your job                           | jane_doe_acme_com_patient_journey_job                                                                              |
> | Your Markdown report               | out/reports/DATA_QUALITY_REPORT.md, in your lab folder                                                             |

### Step 1 · Load the lab helpers

Run the **two** code cells under **Step 1**.

- The second cell adds a **catalog** box at the top of the notebook. Enter the name of the catalog you would like to use. Then run the cell.
- You can change the catalog. If you do, re-run the cell.

**Expected output:** _Signed in as <your email>. Lab folder: … Catalog: …_

### Step 2 · See your names

Run the cell under **Step 2**.

**Expected output:** a yellow box with your user prefix in large letters and the names of everything you will create. In the cells that follow, `lab.n` holds these names: for example `lab.n["landing"]` is your landing volume and `lab.n["silver"]` your silver schema.

### Step 3 · Create your schemas and landing volume

Run the cell under **Step 3**.

**Expected output:** _Created:_ followed by your five schemas and your landing volume, and five links. Click one link: it opens **Catalog Explorer** on your schema.

### Step 4 · Land the data

Run the cell under **Step 4**. It takes about a minute.

**Expected output:** _16 file(s) landed, 0 already there_, followed by a table listing 8 patient files.

### Step 5 · Define your pipeline

The cell under **Step 5** holds the definition of your **pipeline**, a Lakeflow Spark Declarative Pipeline on serverless compute. It has two exercises:

- **libraries:** the code the pipeline runs, the Python files in `lab/pipeline/transformations` of your lab folder (`lab.lab_folder`).
- **configuration:** the values that code reads with `spark.conf.get`: `landing_path` (your landing volume) and the names of your bronze, silver and gold schemas (`bronze_schema`, `silver_schema`, `gold_schema`).

Leave the other settings as they are. Run the cell. It checks your definition before it creates your pipeline. If something is missing, it creates nothing and lists what to fix, for example _libraries is empty: point the pipeline at your transformations folder, with a glob that includes every file in it_. Fix it and run the cell again.

**Expected output:** _Pipeline created: …\_patient_journey_pipeline_.

### Step 6 · Define your job

The cell under **Step 6** holds the definition of your **job**. It runs two tasks: your pipeline, then the data quality report, which describes the pipeline's last update. It has two exercises:

- **Task 1**, _patient_journey_tracking_pipeline_: run your pipeline. Step 5 left its id in `pipeline_id`.
- **Task 2**, _data_quality_report_: run after task 1, **even if the pipeline failed**. That is when the report matters most. Look at `depends_on` and `run_if`.

Run the cell. Like Step 5, it checks your definition first.

**Expected output:** _Job created: …\_patient_journey_job_ and links to your pipeline code, pipeline, job and tables.

> **Checkpoint 1.** Wait for your facilitator before Part 2.

### Part 1 recap

You created your schemas and landing volume, landed the data in it, and defined your pipeline and job. Your pipeline's silver and gold code isn't finished yet: in Part 2 you complete it in the pipeline editor, one layer at a time, and build each layer's tables.

## Part 2 · Write the pipeline, in the pipeline editor

Open the **Pipeline** link from Step 6 (in a new tab) and click **Edit pipeline**. The pipeline editor opens with your three files on the left. They _are_ the pipeline. In this part you run one file at a time with **Run file**, from bronze to gold, since each layer reads the one before it.

### Step 7 · Bronze

Open **01_bronze.py** and read it. It reads the raw CSV files with Auto Loader into two bronze tables, exactly as they arrive, with each file's details (`_metadata`). Bronze is given: there is nothing to fill in.

Click **Run file**. The graph shows _patients_bronze_ (23,461 rows) and _conditions_bronze_ (1,222,410 rows).

> **Checkpoint 2.**

### Step 8 · Silver

Open **02_silver.py**. It types and cleans the data and checks it with **expectations**: data quality rules such as _valid_gender_. A warning (`expect`) counts the rows that fail. A drop (`expect_or_drop`) also leaves them out. **patients_scd2** keeps the history of every patient record (SCD Type 2). Fill in the exercises:

- drop the patients whose gender is not M or F;
- warn about a death date before the birth date (_valid_lifespan_);
- take each record's **file_time** from when its file arrived in your landing volume;
- keep every version of each patient, with an **AUTO CDC** flow.

Click **Run file**. The graph shows _patients_silver_ (23,453 rows), _conditions_silver_ (1,222,410 rows) and _patients_scd2_ (23,453 rows). Click _patients_silver_ in the graph to see how many rows each rule passed or dropped.

> **Checkpoint 3.**

### Step 9 · Gold

Open **03_gold.py**. It builds the analytics: current patients with their conditions, and active conditions by city. Fill in the exercises:

- keep only the active conditions of living patients;
- count each patient once per condition and city, with their average age.

Click **Run file**. The graph shows _patients_conditions_ (1,221,626 rows) and _active_conditions_summary_ (26,471 rows). Then click **Run pipeline** to run all three files together.

> **Checkpoint 4.**

**If you change a file after its tables were built:** bronze and silver are **streaming tables**, and a normal run only reads new files, so your fix doesn't reach the rows already there. Click **Run file with full table refresh** instead. Gold tables (**materialized views**) are rebuilt on every run.

### Part 2 recap

Your pipeline now builds all seven tables: the raw files in bronze, typed and validated data with each patient's history in silver, and the analytics in gold. In Part 3 you run it as part of your job, check every layer with `lab.check()`, read the data quality report, and load a change batch to see the patient history at work.

## Part 3 · Run the job and explore the results (notebook)

Go back to the notebook.

### Step 10 · Run the job

Run the cell under **Step 10**. It runs your pipeline, then the data quality report. The cell keeps printing progress until the job finishes, usually in **3 to 6 minutes**. If many people start at the same moment, the run may show **QUEUED** first. It starts automatically.

**Expected output:** the last line reads **Finished: SUCCESS**, with a link to the job run.

### Step 11 · Check each layer, then look at the results

Run the first cell under **Step 11**, `lab.check()`. It compares each layer's row counts with the completed pipeline's. It also checks the silver exercises that leave the counts the same: its expectations, and that each patient version starts when its file arrived. It prints one line per layer: **OK**, or the layer's first problem, with a hint. For example: _silver: patients_silver has 23,461 rows, expected 23,453: is valid_gender dropping the patients that fail it (expect_or_drop)?_

Fix that exercise in the pipeline editor, then run the job again and `lab.check()` again, until every layer says **OK**. After you change a bronze or silver file, run the job with `lab.run_job(full_refresh=True)` (in a new cell): a normal run doesn't apply your fix to the rows already there. After you add an expectation, a normal run is enough.

Then run the other two cells. The first shows how many rows each table has. When every layer is OK, you see:

| Table                     | Rows      |
| ------------------------- | --------- |
| patients_bronze           | 23,461    |
| conditions_bronze         | 1,222,410 |
| patients_silver           | 23,453    |
| conditions_silver         | 1,222,410 |
| patients_scd2             | 23,453    |
| patients_conditions       | 1,221,626 |
| active_conditions_summary | 26,471    |

The second lists the most common active **clinical disorders** among living patients (for example _Essential hypertension_ and _Anemia_). Try changing the SQL, for example the LIMIT or the category, and run it again.

### Step 12 · Read your data quality report

Run the cell under **Step 12**. The report appears in the notebook. It lists every table, how many rows were written and dropped, and every data quality rule.

**Look for:** once your _valid_gender_ rule drops rows, _patients_silver_ dropped **8 rows** (0.03%). Those 8 patients have gender **Male** or **Female** instead of **M** or **F**, so the **valid_gender** rule removed them. Every other rule shows 0 failures.

The cell also links to **Your data quality report (Markdown)**, the file `out/reports/DATA_QUALITY_REPORT.md` in your lab folder. It is the same report as Markdown, shown formatted: anyone you share it with can read it without running anything. The job writes it again on every run.

### Explore in the Databricks UI

- **Catalog Explorer:** click **Catalog** in the left sidebar, then your lab catalog → **…\_patient_journey_gold** → **active_conditions_summary**. The **Overview** tab shows its columns and description, and the **Lineage** tab shows which tables it is built from. (The **Sample data** tab needs a SQL warehouse, which this lab does not use. To browse rows, add a cell to your notebook with `display(spark.table(lab.t("gold", "active_conditions_summary")))` and run it.)
- **Job:** on your job's page, open the latest run to see both tasks (the pipeline, then the report) and their durations.

### Step 13 · Load a change batch and see the patient history

Four patients have moved to a new city. Run the cell under **Step 13**. It copies their new records into your landing volume, runs the job again (another 3 to 6 minutes), then shows their history.

**Expected output:** a table with **8 rows**: 4 patients, each with their **old** city (with a _valid_to_ date, _is_current = false_) and their **new** city (_is_current = true_). Your pipeline kept both versions automatically; that is SCD Type 2. Your row counts now include them: patients_scd2 has 23,457 rows, 4 of them closed. The cell also runs `lab.check()` against the counts with the change batch. If `lab.check()` points at a bronze or silver table, fix it and run `lab.run_job(full_refresh=True)` as before: the history is ordered by when each file arrived in your landing volume, so a full refresh keeps it.

**Note:** your data quality report now describes this second run, which only processed the 4 new records.

### Step 14 · Clean up (only when your facilitator asks)

In the cell under **Step 14**, change `I_AM_SURE = False` to `I_AM_SURE = True`, then run it. It deletes **your** job, pipeline, schemas (with their tables and landing volume) and the reports in `out/reports`, and nobody else's. The rest of your lab folder stays.

### Part 3 recap

You ran your job end to end, checked every layer, read the data quality report on your pipeline's run, and saw SCD Type 2 record four patients' moves. To keep learning, see [Furthering your Databricks skills](../README.md#furthering-your-databricks-skills) in the README.

## Troubleshooting

| What you see                                                                                    | What to do                                                                                                                                                                                                                 |
| ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| _NameError: name 'lab' is not defined_ (or _'Lab'_)                                             | Your session restarted. Run the two cells under Step 1 again, then Step 2, then continue.                                                                                                                                  |
| _Run the 'See your names' cell (step 2) first_                                                  | Run the cell under Step 2, then continue.                                                                                                                                                                                  |
| No **Serverless** option under **Connect**                                                      | Pick the compute named **Serverless** (it may be at the top of the list). If none is available, ask your facilitator.                                                                                                      |
| _PERMISSION_DENIED_ when creating your schemas                                                  | Check the **catalog** box at the top of the notebook. If it is the one your facilitator gave you, ask them: your account may not be able to create schemas in it.                                                          |
| _Your pipeline definition isn't ready yet_ or _Your job definition isn't ready yet_             | Nothing was created. Fix each line it lists, in the cell you ran (Step 5 or Step 6), then run that cell again.                                                                                                             |
| _No pipeline yet: run the cell under Step 5 first_                                              | Run the cell under Step 5, then Step 6 again.                                                                                                                                                                              |
| _No job yet: run the cell under Step 6 first_                                                   | Run the cell under Step 6, then continue.                                                                                                                                                                                  |
| Step 10 shows **QUEUED** or **PENDING** for a few minutes                                       | Many people are running at once. Wait; it starts automatically.                                                                                                                                                            |
| _The job run did not succeed_ (after _Finished: FAILED_, _CANCELED_ or _SUCCESS_WITH_FAILURES_) | The message names the tasks that failed and ends with the job run link. Open it, click the red task, and read the error. Then run the same cell (Step 10 or Step 13) again. If it fails twice, ask your facilitator.       |
| _No report yet: run the job first_                                                              | Finish Step 10 (Finished: SUCCESS), then run Step 12 again.                                                                                                                                                                |
| `lab.check()` says a table _doesn't exist yet_                                                  | Run the job (Step 10), then `lab.check()` again.                                                                                                                                                                           |
| `lab.check()` still shows the same count after your fix                                         | If the table is in bronze or silver, run `lab.run_job(full_refresh=True)`, then `lab.check()` again. This is safe after Step 13 too: the patient history is ordered by when each file arrived, so a full refresh keeps it. |
| In the pipeline editor, **Run file** fails because a table it reads can't be found              | The file reads a table from an earlier file that hasn't been built yet. Run the earlier files first (bronze, then silver), or click **Run pipeline**.                                                                      |
| Some tables show 0 written records in the report                                                | Normal on a rerun: the pipeline only processes new files.                                                                                                                                                                  |
| Cleanup says _Nothing deleted_                                                                  | Set `I_AM_SURE = True` in that cell and run it again.                                                                                                                                                                      |

## Questions

**Can other people see my work?** No. Your schemas, tables, pipeline and job belong to you.

**What is my user prefix?** Your email address in lowercase, with every character other than letters and digits replaced by `_`. Step 2 shows it.

**Can I run everything again?** Yes. Every cell is safe to run again, and the job only processes files it has not seen before.

**Is this real patient data?** No. It is synthetic data generated by Synthea; the people and records are fictional.
