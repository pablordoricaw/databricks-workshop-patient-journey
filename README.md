# Databricks Workshop: Patient Journey

![Platform: Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)
![Lakeflow](https://img.shields.io/badge/Lakeflow-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAIVBMVEX%2F%2F%2F%2F8w778wbz%2Bwr38wb36v7r7wLv%2FYEb%2FYUj%2FYEf%2FX0ZHYPIGAAAAAXRSTlMAQObYZgAAAAFvck5UAc%2Bid5oAAABuSURBVCjPrZFJDsAgDAPDkgby%2FweXUIKEoad2DlwGY0sQ%2FUqIAxQxDeKbSPkgmNtxoWDj9NhMcsgGGoYRUgxpu1HUjsx9IJQoo9BuSjPB8PJaZ2RFjKK95YA16QNcUDeYFA9sT4qv2LrE%2Bfz3CzeqUAS0Uz86oQAAAABJRU5ErkJggg%3D%3D)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAGFBMVEX%2F%2F%2F%2F%2FX0b6vrn6v7r%2Bwr3%2FX0X%2FXkT%2FYEfA0FutAAAAAXRSTlMAQObYZgAAAAFvck5UAc%2Bid5oAAABvSURBVCjPpZFLDoAwCET5Ve5%2FY22mkhaLMZENKS8wUyD6E8yboiiA6lpXM0VO5AY28ojWR6CjpzaLSojNJo5VMD2fdgXzmd25UchdAE7YO4FDWYFnUI162VVlN3%2FQo7NaCZzYZonz2hMoD1Wf9nucAaUBuSTbLk8AAAAASUVORK5CYII%3D)
![Genie Code](https://img.shields.io/badge/Genie_Code-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAElBMVEX%2F%2F%2F%2F%2FXkX%2FX0b%2FYEf6v7r9wbybda%2B9AAAAAXRSTlMAQObYZgAAAF5JREFUKM%2FNkFEOgDAIQ6HA%2Fa8soC4Y2TL%2F7A%2FkdSsEop%2BIJxzSO4C0DjsXcB%2BF2ZCrqvZbFa6pu7FheGsupSxWPyTK15UPw8KogyP%2BTHnyusCbr24b6o%2Fo4i9RuzoAg%2BABjmebNh0AAAAASUVORK5CYII%3D)

A hands-on workshop: each participant builds a Lakeflow Spark Declarative Pipeline that tracks the
patient journey. Patient and condition files land in a Unity Catalog volume, flow through
bronze → silver → gold with data quality expectations and SCD Type 2 patient history, and a job
publishes a data quality report after every run. Everything runs from a notebook in the workspace,
on serverless compute: no CLI, no admin rights.

The sample data is [Synthea](https://synthetichealth.github.io/synthea/)
synthetic EHR data (Massachusetts): 23,461 patients and 1.22 M conditions. No
real patient information is involved.

## Run the lab

The lab runs from your **lab folder**, a copy of this repository in your workspace home folder.

- **On Vocareum:** the lab folder `databricks-workshop-patient-journey` is already in your home folder,
  and you have your own catalog.
- **In your own workspace:** fork this repository, then in the workspace open **Workspace → Home →
  Create → Git folder** and paste your fork's URL. You need serverless compute, permission to create
  pipelines and jobs, and a catalog where you can create schemas (`USE CATALOG` and `CREATE SCHEMA`).

Then open `lab/patient_journey_lab` in your lab folder, connect to **Serverless**, and run the cells
top to bottom. The lab has three parts: in the notebook you set up and write your pipeline and job
definitions; in the pipeline editor you write the pipeline code, bronze, silver, then gold; back in the
notebook you run the job, check each layer, read the report and load a change batch. The
step-by-step guide is [docs/LAB_GUIDE.md](docs/LAB_GUIDE.md).

## What you create

Every object starts with your **user prefix**: your email address made safe for object names
(`jane.doe@acme.com` → `jane_doe_acme_com`), so participants never collide, even in a shared catalog.
You own everything you create, and nobody else can see it unless you share it.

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

You write the definitions of the pipeline and the job in the notebook; the helpers check them and
create both. The pipeline `<prefix>_patient_journey_pipeline` runs the Python in
`src/pipeline/transformations` of your lab folder, where it is. The job `<prefix>_patient_journey_job`
has two tasks:

1. `patient_journey_tracking_pipeline` runs the pipeline update (serverless).
2. `data_quality_report` (runs even when the update fails) reads the event log and produces the
   report (rows written and dropped per table, results per expectation, recommendations) twice:
   - `reports/latest.html` in the landing volume (styled HTML, plus one file per update);
   - the notebook `<prefix>_data_quality_report` in the folder `<prefix>_patient_journey_reports` of your
     home folder: the same report as Markdown cells, so anyone you share it with reads it without
     running anything. It is overwritten on every run, links to the job run, and ends with a cell that
     loads the styled HTML from the volume.

The pipeline and job carry the tags `lab=patient-journey-lab` and `user_prefix=<prefix>`. The last
notebook step deletes exactly your lab objects (your job, pipeline, schemas and reports folder) and
keeps your lab folder.

Data quality rules: `valid_patient_id`, `valid_gender` and `valid_condition_description` drop rows;
`valid_birthdate`, `valid_lifespan` and `valid_start_date` only record. The sample data has 8 patients
with `Male`/`Female` instead of `M`/`F`, so the first report shows 8 rows dropped by `valid_gender`.

## Repository layout

```
lab/patient_journey_lab.py               the lab notebook participants run, with the pipeline and job definitions to fill in
lab/lab_helpers.py                       helpers it loads with %run: names, schemas, sample data, definition checks, cleanup
src/pipeline/transformations/            01 bronze, 02 silver, 03 gold (Python, pyspark.pipelines), with exercises to fill in
src/pipeline/explorations/               ad-hoc event log queries (SQL notebook)
src/notebooks/                           data_quality_report notebook + dq_report.py (SQL, HTML, Markdown)
data/                                    sample data, gzip CSV (patients, conditions, patients_delta)
scripts/test.sh                          offline tests
scripts/expected_counts.py               expected row counts for a run, computed from data/
```

## Tests

```bash
./scripts/test.sh                    # offline: lab helpers, report rendering, data contract
python3 scripts/expected_counts.py   # numbers a live run should match
```

On the Databricks network, set `PIP_INDEX_URL=https://pypi-proxy.dev.databricks.com/simple/` first.

## Background

Adapted from a Databricks HLS data-engineering workshop pipeline.
