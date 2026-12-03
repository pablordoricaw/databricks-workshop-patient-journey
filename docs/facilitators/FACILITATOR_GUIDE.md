# Patient Journey Lab: facilitator guide

How to run one delivery of the workshop, on Vocareum or in the participants' own workspace: what to set up before the session, how to lead it through its four checkpoints, and what to clean up after it. Participants follow the [lab guide](../LAB_GUIDE.md); keep it open too, since this guide refers to its steps.

This guide lives on `dev` only, like the solutions: the release strips `docs/facilitators/` from `main`, so participants never see it. The code under each checkpoint is filled in from `solutions/` by `make skeleton`. Don't edit it between the `<!-- solution: … -->` and `<!-- end solution -->` lines: edit the solution, then run `make skeleton`.

## Before the session

### Both deliveries

- **Run the lab yourself**, from Step 1 to Step 14, as the kind of user participants will be (not a workspace admin), in the same workspace or on the same Vocareum course. Do Part 2 in the pipeline editor the way participants will, with **Run file** on each file, and check that the graph shows the row counts below at each checkpoint.
- **Know the release** you're delivering. Participants get the lab files of one release tag: the newest one on `main` for an own-workspace delivery, and the one you deploy on Vocareum.

### Own-workspace delivery

Each participant gets the lab files into the workspace one of two ways: they fork the repository and open their fork as a Git folder, or they download the repository as a ZIP and import it into their home folder. Use the ZIP import where Git folders aren't available. Check in that workspace, for the participants' accounts or their group:

- **The lab catalog:** they have `USE CATALOG` and `CREATE SCHEMA` on it. Tell them its name if it isn't their workspace's current catalog: they type it into the catalog box in Step 1.

  ```sql
  GRANT USE CATALOG, CREATE SCHEMA ON CATALOG <lab catalog> TO `<participants' group>`;
  ```

- **Serverless compute:** their access to serverless ("Default Automated Compute") hasn't been removed. The notebook, the pipeline and the job all run on serverless.
- **Git folders:** if participants will use a Git folder and the workspace has a Git URL allowlist, the allowlist includes `github.com`. Participants who import the ZIP don't need Git folders.

Then **test one clone and one setup run** as a participant: fork and create the Git folder (or import the ZIP), and run Steps 1 to 6. This catches each of the three problems above before the room does.

### Vocareum delivery

Vocareum provisions the workspace and gives each participant their own catalog, and the lab files arrive in the content ZIP. Every delivery uses the same course, assignment and part (`docs/facilitators/vocareum/part.json`).

1. **Deploy the courseware** of the release, from the `dev` checkout (CONTRIBUTING.md, "Vocareum Courseware"):

   ```bash
   make vocareum-deploy DRY_RUN=1    # what a deploy would send; needs no token
   make vocareum-deploy              # needs VOCAREUM_PAT in the environment
   ```

   A deploy also sets the part's settings from `part.json`: up to 100 users per workspace (`databricks_maxusers`, the usual limit for labs that run pipelines), the session length, and `endlab: terminate`, which ending a session needs to clean up.
2. **Size the Fleet to the headcount:** one lab per participant (80 participants, 80 labs), created well before the session so the workspaces are built when the room sits down. Create it once: a new Fleet terminates the previous one and gains no capacity.
3. **Run one test session:** in the course, **Class → My Student View** launches a lab as a student without using your budget. Check that the lab folder is in your home folder, then run Steps 1 to 10.

Tell participants to use Chrome or Firefox, not Safari, and not a private (Incognito) window: the workspace's sign-in runs in a frame those block.

## During the session

The lab takes about an hour:

| | Where | Steps | Minutes | Ends with |
|---|---|---|---|---|
| Before you start | Workspace | | 5 | the lab notebook connected to serverless |
| Part 1 | Notebook | 1 to 6 | 15 | checkpoint 1 |
| Part 2 | Pipeline editor | 7 to 9 | 20 | checkpoints 2, 3 and 4 |
| Part 3 | Notebook | 10 to 14 | 25 | the patient history, then cleanup |

At each checkpoint, wait until most of the room is done, then share your screen on that checkpoint's solution below and walk through it. Paste an exercise's code into the session chat for anyone who is behind, so they can catch up and continue with everyone.

**How to tell a participant is done:** checkpoint 1 is done when the Step 6 cell shows its links, since `lab.create_pipeline()` and `lab.create_job()` check the definitions before they create anything. At checkpoints 2 to 4, the pipeline editor's graph shows each table's row count after **Run file**. The counts can't show everything: whether `valid_lifespan` is declared, and whether each patient version starts when its file arrived. `lab.check()` checks those, and every count, in Part 3 (Step 11), after the job run.

### Checkpoint 1 · The pipeline and job definitions (end of Part 1)

Done: the Step 6 cell shows *Job created: …_patient_journey_job* and its links. If a definition is incomplete, the cell lists what to fix and creates nothing.

<!-- solution: solutions/lab/patient_journey_lab.py -->
From [`solutions/lab/patient_journey_lab.py`](../../solutions/lab/patient_journey_lab.py):

**the code the pipeline runs: a glob that includes every file in src/pipeline/transformations of your lab folder (lab.lab_folder)**

```python
"libraries": [{"glob": {"include": f"{lab.lab_folder}/src/pipeline/transformations/**"}}],
```

**the values the code reads with spark.conf.get: landing_path (your landing volume), bronze_schema, silver_schema and gold_schema**

```python
"configuration": {
    "landing_path": lab.n["landing"],
    "bronze_schema": lab.n["bronze"],
    "silver_schema": lab.n["silver"],
    "gold_schema": lab.n["gold"],
},
```

**task 1, "patient_journey_tracking_pipeline": run your pipeline (a pipeline_task with your pipeline_id)**

```python
{"task_key": "patient_journey_tracking_pipeline", "pipeline_task": {"pipeline_id": pipeline_id}},
```

**run after task 1, even if the pipeline failed (depends_on and run_if)**

```python
"depends_on": [{"task_key": "patient_journey_tracking_pipeline"}],
"run_if": "ALL_DONE",
```
<!-- end solution -->

### Checkpoint 2 · Bronze (Step 7)

Done: after **Run file** on `01_bronze.py`, the graph shows *patients_bronze* (23,461 rows) and *conditions_bronze* (1,222,410 rows). Bronze is given, so this checkpoint is a walk-through of the file: Auto Loader, and the file details (`_metadata`) that silver's `file_time` reads.

<!-- solution: solutions/src/pipeline/transformations/01_bronze.py -->
From [`solutions/src/pipeline/transformations/01_bronze.py`](../../solutions/src/pipeline/transformations/01_bronze.py): nothing to fill in.
<!-- end solution -->

### Checkpoint 3 · Silver (Step 8)

Done: after **Run file** on `02_silver.py`, the graph shows *patients_silver* (23,453 rows: the 8 patients with gender *Male* or *Female* dropped), *conditions_silver* (1,222,410) and *patients_scd2* (23,453). Clicking *patients_silver* shows `valid_lifespan` among its rules, as a warning with 0 failures. A participant who changed `02_silver.py` after its tables were built needs **Run file with full table refresh**: these are streaming tables.

<!-- solution: solutions/src/pipeline/transformations/02_silver.py -->
From [`solutions/src/pipeline/transformations/02_silver.py`](../../solutions/src/pipeline/transformations/02_silver.py):

**drop the patients whose gender is not M or F**

```python
@dp.expect_or_drop("valid_gender", "gender IN ('M', 'F')")
```

**warn about (but keep) a death date before the birth date, as valid_lifespan**

```python
@dp.expect("valid_lifespan", "deathdate IS NULL OR deathdate >= birthdate")
```

**file_time is when the record's file arrived in the landing volume: its modification time, from bronze's _metadata column**

```python
F.col("_metadata.file_modification_time").alias("file_time"),
```

**keep every version of each patient: an AUTO CDC flow from patients_silver, keyed by patient_id, sequenced by file_time, as SCD Type 2**

```python
dp.create_auto_cdc_flow(
    target=f"{SILVER}.patients_scd2",
    source=f"{SILVER}.patients_silver",
    keys=["patient_id"],
    sequence_by="file_time",
    except_column_list=["ingestion_time", "file_time"],
    stored_as_scd_type=2,
)
```
<!-- end solution -->

### Checkpoint 4 · Gold (Step 9)

Done: after **Run file** on `03_gold.py`, the graph shows *patients_conditions* (1,221,626 rows) and *active_conditions_summary* (26,471). Then **Run pipeline** runs all three files together.

<!-- solution: solutions/src/pipeline/transformations/03_gold.py -->
From [`solutions/src/pipeline/transformations/03_gold.py`](../../solutions/src/pipeline/transformations/03_gold.py):

**keep only the active conditions (is_active, a BOOLEAN) and the living patients (no deathdate)**

```python
active = conditions.where("is_active")
living = patients.where(F.col("deathdate").isNull())
```

**one row per condition and city, with patient_count (each patient once) and avg_patient_age (1 decimal)**

```python
.distinct()
.groupBy("condition_description", "condition_category", "city")
.agg(
    F.count("*").alias("patient_count"),
    F.round(F.avg("age"), 1).alias("avg_patient_age"),
)
```
<!-- end solution -->

### Part 3

No checkpoint. Step 11's `lab.check()` is where every participant confirms the whole pipeline: each layer should say **OK**. Step 10's job run takes 3 to 6 minutes, longer if the whole room starts it at once (runs queue, then start on their own). The lab guide's troubleshooting table covers the usual messages. A participant whose `lab.check()` still shows a bronze or silver problem after a fix runs `lab.run_job(full_refresh=True)`, which is safe after the change batch (Step 13) too.

### Don't change `main` during a session

Don't push fixes to `main` while a delivery is running. Fix a problem live, in the participant's own files or in a cell, and ship the fix in a release after the delivery. A participant's lab files hold the exercises they filled in, so a sync of a forked Git folder during the session would give them merge conflicts. The lab guide tells them not to sync their fork during a session.

## After the session

- **Own-workspace delivery:** ask each participant to run Step 14 (`I_AM_SURE = True`). It deletes exactly their lab objects (job, pipeline, schemas with their tables and landing volume, reports folder) and keeps their lab folder (and their fork, if they used one). To find what's left, look for pipelines and jobs tagged `lab: patient-journey-lab` (the `user_prefix` tag names the participant), schemas named `<user prefix>_patient_journey_*` in the lab catalog, and `<user prefix>_patient_journey_reports` folders in home folders.
- **Vocareum delivery:** ending a session (or its expiry) runs Vocareum's session end, because the part's `endlab` is `terminate`. As far as we know, it deletes the participant's catalog, with their schemas, tables and landing volume, and removes them from the workspace, but keeps their pipeline and job definitions. The custom session end (#13) will delete those and confirm the rest. Until then, ask participants to run Step 14 before they end their session.
- **Ship what you fixed live** in the next release, then deploy it on Vocareum before the next delivery.
