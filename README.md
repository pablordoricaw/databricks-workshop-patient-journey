# Databricks Workshop: Patient Journey

![Platform: Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)
![Lakeflow](https://img.shields.io/badge/Lakeflow-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAIVBMVEX%2F%2F%2F%2F8w778wbz%2Bwr38wb36v7r7wLv%2FYEb%2FYUj%2FYEf%2FX0ZHYPIGAAAAAXRSTlMAQObYZgAAAAFvck5UAc%2Bid5oAAABuSURBVCjPrZFJDsAgDAPDkgby%2FweXUIKEoad2DlwGY0sQ%2FUqIAxQxDeKbSPkgmNtxoWDj9NhMcsgGGoYRUgxpu1HUjsx9IJQoo9BuSjPB8PJaZ2RFjKK95YA16QNcUDeYFA9sT4qv2LrE%2Bfz3CzeqUAS0Uz86oQAAAABJRU5ErkJggg%3D%3D)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAGFBMVEX%2F%2F%2F%2F%2FX0b6vrn6v7r%2Bwr3%2FX0X%2FXkT%2FYEfA0FutAAAAAXRSTlMAQObYZgAAAAFvck5UAc%2Bid5oAAABvSURBVCjPpZFLDoAwCET5Ve5%2FY22mkhaLMZENKS8wUyD6E8yboiiA6lpXM0VO5AY28ojWR6CjpzaLSojNJo5VMD2fdgXzmd25UchdAE7YO4FDWYFnUI162VVlN3%2FQo7NaCZzYZonz2hMoD1Wf9nucAaUBuSTbLk8AAAAASUVORK5CYII%3D)
![Genie Code](https://img.shields.io/badge/Genie_Code-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAElBMVEX%2F%2F%2F%2F%2FXkX%2FX0b%2FYEf6v7r9wbybda%2B9AAAAAXRSTlMAQObYZgAAAF5JREFUKM%2FNkFEOgDAIQ6HA%2Fa8soC4Y2TL%2F7A%2FkdSsEop%2BIJxzSO4C0DjsXcB%2BF2ZCrqvZbFa6pu7FheGsupSxWPyTK15UPw8KogyP%2BTHnyusCbr24b6o%2Fo4i9RuzoAg%2BABjmebNh0AAAAASUVORK5CYII%3D)

A hands-on workshop where you build a **Lakeflow Spark Declarative Pipeline** that tracks the patient journey, **entirely in the Databricks Workspace UI with no local setup**. Patient and condition files land in a Unity Catalog volume and flow through bronze, silver and gold, with data quality expectations and SCD Type 2 patient history. A job then publishes a data quality report after every run.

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

You start with the data files in your **landing volume**. The pipeline reads them with Auto Loader into **bronze** (exactly as they arrive), types and checks them in **silver** with data quality expectations and an AUTO CDC flow that keeps every version of each patient, and builds the analytics in **gold**. Every update writes to the pipeline's **event log**, and the job's second task turns that log into a **data quality report**.

## Table of Contents

- [What you'll build in the workshop](#what-youll-build-in-the-workshop)
  - [The workshop path](#the-workshop-path)
  - [What you create](#what-you-create)
  - [Repository layout](#repository-layout)
- [Getting started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Get the workshop into your workspace](#get-the-workshop-into-your-workspace)
  - [You've got the code, now what?](#youve-got-the-code-now-what)
- [How you know you passed: lab.check()](#how-you-know-you-passed-labcheck)
- [Genie Code Usage Policy](#genie-code-usage-policy)
- [Workshop releases](#workshop-releases)
- [Furthering your Databricks skills](#furthering-your-databricks-skills)

## What you'll build in the workshop

Every participant builds the same pipeline and job:

1. **Set up** your schemas and landing volume in a catalog you can use, and land the data in it.
2. **Define the pipeline and the job** in the lab notebook. The lab checks each definition and creates it.
3. **Bronze**: ingest the raw CSV files with Auto Loader into streaming tables.
4. **Silver**: type and validate the data with expectations, and keep the patient history (SCD Type 2) with AUTO CDC.
5. **Gold**: build the analytics, current patients with their conditions and active conditions by city.
6. **Run the job** and read the data quality report it publishes.
7. **Load a change batch** and watch the patient history record each move.

Your exercises are marked `# TODO:` in the code, each with a hint. Everything runs in the **Databricks Workspace UI**: there is no terminal, no local `git`, no CLI and no admin action required.

### The workshop path

The lab has three parts and four checkpoints. The step-by-step guide is [docs/LAB_GUIDE.md](docs/LAB_GUIDE.md).

```
Part 1 · The lab notebook (lab/patient_journey_lab)
  Steps 1-4     Load the helpers, see your names, create your schemas and volume, land the data
  Steps 5-6     Define your pipeline and your job                              Checkpoint 1
Part 2 · The pipeline editor
  Step 7        01_bronze.py: given, run it                                    Checkpoint 2
  Step 8        02_silver.py: expectations, file arrival time, AUTO CDC        Checkpoint 3
  Step 9        03_gold.py: active conditions, summary by city                 Checkpoint 4
Part 3 · The lab notebook again
  Step 10       Run the job
  Step 11       Check each layer with lab.check(), then look at the results
  Step 12       Read your data quality report
  Step 13       Load a change batch and see the patient history
  Step 14       Clean up (when your facilitator asks)
```

### What you create

Every object starts with your **user prefix**:

- your email address made safe for object names (`jane.doe@acme.com` → `jane_doe_acme_com`)

So participants' objects never collide, even in a shared catalog.

```
<catalog>
├── <prefix>_patient_journey_raw      volume landing/  patients/  conditions/  reports/
├── <prefix>_patient_journey_bronze   patients_bronze, conditions_bronze      streaming tables, raw strings + _metadata
├── <prefix>_patient_journey_silver   patients_silver, conditions_silver      typed, validated (expectations)
│                                     patients_scd2                           SCD Type 2 history (AUTO CDC)
├── <prefix>_patient_journey_gold     patients_conditions                     current patients × conditions, age at refresh
│                                     active_conditions_summary               active conditions of living patients, by city
└── <prefix>_patient_journey_logs     event_log_patient_journey               pipeline event log
```

The pipeline `<prefix>_patient_journey_pipeline` runs the Python in `lab/pipeline/transformations` of your lab folder, where it is. The job `<prefix>_patient_journey_job` has two tasks:

1. `patient_journey_tracking_pipeline` runs the pipeline update (serverless).
2. `data_quality_report` (runs even when the update fails) reads the event log and produces the report (rows written and dropped per table, results per expectation, recommendations) twice:
   - `reports/latest.html` in the landing volume (styled HTML, plus one file per update);
   - `out/reports/DATA_QUALITY_REPORT.md` in your lab folder: the same report as a Markdown file, which the workspace shows formatted, so anyone you share it with reads it without running anything. It is overwritten on every run, links to the job run, and ends with the path of the styled HTML in the volume.

The pipeline and job carry the tags `lab=patient-journey-lab` and `user_prefix=<prefix>`. The last step of the lab notebook deletes exactly your lab objects (your job, pipeline, schemas and the reports in `out/reports`) and keeps the rest of your lab folder.

Data quality rules: `valid_patient_id`, `valid_gender` and `valid_condition_description` drop rows; `valid_birthdate`, `valid_lifespan` and `valid_start_date` only record. The data has 8 patients with `Male`/`Female` instead of `M`/`F`, so the first report shows 8 rows dropped by `valid_gender`.

### Repository layout

```
databricks-workshop-patient-journey/
├── lab/
│   ├── patient_journey_lab.py       The lab notebook you run, with the pipeline and job definitions to fill in
│   ├── lab_helpers.py               Helpers it loads with %run: names, schemas, landing the data, definition checks, lab.check(), cleanup
│   ├── pipeline/
│   │   ├── transformations/         01_bronze.py, 02_silver.py, 03_gold.py (pyspark.pipelines), with exercises to fill in
│   │   └── explorations/            Ad-hoc event log queries (SQL notebook)
│   └── data_quality_report/         The data_quality_report notebook and dq_report.py (SQL, HTML, Markdown)
├── out/reports/                     DATA_QUALITY_REPORT.md, written by your job (not in the repository, Git ignores out/)
├── data/                            The data, gzip CSV (patients, conditions, patients_delta)
├── docs/
│   └── LAB_GUIDE.md                 The step-by-step lab guide
├── scripts/                         Offline tests (test.sh) and the expected row counts (expected_counts.py)
└── tests/                           The offline test suite
```

## Getting started

### Prerequisites

- **On Vocareum:** nothing. Your workspace, catalog and lab folder are ready.
- **In your own workspace:**
  - **serverless compute** for notebooks, jobs and pipelines;
  - permission to create **pipelines and jobs**;
  - a **catalog** where you can create schemas (`USE CATALOG` and `CREATE SCHEMA`).

### Get the workshop into your workspace

The lab runs from your **lab folder**, a copy of this repository in your workspace home folder.

#### On Vocareum

The lab folder `databricks-workshop-patient-journey` is already in your home folder, and you have your own catalog. Skip to [You've got the code, now what?](#youve-got-the-code-now-what).

#### In your own workspace: fork, then clone your fork as a Git folder

1. **Fork** this repository to your own GitHub account (top-right **Fork** button on GitHub).
2. In Databricks, open **Workspace → Home → Create → Git folder**.
3. Paste the **HTTPS URL of your fork** (for example `https://github.com/<you>/databricks-workshop-patient-journey`) and click **Create Git folder**.

> [!IMPORTANT]
> Don't pull or sync your fork during a session, on GitHub or in the Git folder: keep your lab files as they were when you started, with the code you wrote.

#### In your own workspace: download repo and upload to workspace

1. Download the `main` branch of this repo as a .zip file.
2. In Databricks, go to **Workspace → Home**, and click on the three dots menu next to the Share button.
3. Click on **Import**, drag and drop or select the .zip file, and click **Import**.

### You've got the code, now what?

Open the workshop directory, and open the `docs/LAB_GUIDE.md` file. Follow the guide's instructions and ask for help if you get stuck, run into issues or have a question.

## How you know you passed: lab.check()

The lab checks the **state you built**, the definitions you wrote and the tables they produce, never _how_ you wrote your code. There are three checks, all in the lab notebook (`lab/patient_journey_lab`):

- **Step 5 and Step 6** check your pipeline and job definitions before they create anything. If something is missing, they create nothing and list what to fix, for example _libraries is empty: point the pipeline at your transformations folder, with a glob that includes every file in it_.
- **Step 11** runs `lab.check()` after the job has run. It compares each layer's row counts with the completed pipeline's, and checks the silver exercises that leave the counts the same: the expectations, and that each patient version starts when its file arrived. It prints one line per layer:

  ```python
  lab.check()
  # bronze: OK
  # silver: patients_silver has 23,461 rows, expected 23,453: is valid_gender dropping the patients that fail it (expect_or_drop)?
  # gold: not checked until silver is right
  ```

- **Step 13** runs `lab.check()` again against the counts with the change batch loaded.

Fix the exercise it points at, run the job again (with `lab.run_job(full_refresh=True)` after a change to a bronze or silver file), and run `lab.check()` again. **When every layer says OK, you passed.**

At each of the four checkpoints, your facilitator shows the solution for that part, so everyone can catch up and continue together.

## Genie Code Usage Policy

The goal of the workshop is to provide you with hands-on experience building Lakeflow/SDP pipelines in Databricks. As such, work with Genie Code to amplify your learnings by pair programming and asking lots of questions, rather than have it do the workshop for you.

## Workshop releases

Workshop releases on `main` are identified by annotated [Semantic Version](https://semver.org/) tags (see [GitHub releases](https://github.com/pablordoricaw/databricks-workshop-patient-journey/releases)). Use them to pin a stable workshop version in your fork.

Here is how SemVer translates to this workshop:

- `v1.0.0`: first stable workshop release.
- `v1.1.0`: new exercises, modules, or materially expanded content.
- `v1.1.1`: corrections, clarified instructions, broken-link fixes, or other compatible workshop fixes.
- `v2.0.0`: changes that substantially alter the workshop flow or invalidate prior setup or materials.
- `v1.2.0-rc.1`: optional rehearsal or review release before a major workshop event.

To develop or maintain the workshop, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Furthering your Databricks skills

Want to keep building after the workshop? Explore the official [Databricks Training and Certification](https://www.databricks.com/learn/training/home) catalog for self-paced courses, instructor-led training, and certification paths across data engineering, analytics, and AI.
