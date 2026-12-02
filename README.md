# Databricks Workshop: Patient Journey

![Platform: Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)
![Lakeflow](https://img.shields.io/badge/Lakeflow-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAIVBMVEX%2F%2F%2F%2F8w778wbz%2Bwr38wb36v7r7wLv%2FYEb%2FYUj%2FYEf%2FX0ZHYPIGAAAAAXRSTlMAQObYZgAAAAFvck5UAc%2Bid5oAAABuSURBVCjPrZFJDsAgDAPDkgby%2FweXUIKEoad2DlwGY0sQ%2FUqIAxQxDeKbSPkgmNtxoWDj9NhMcsgGGoYRUgxpu1HUjsx9IJQoo9BuSjPB8PJaZ2RFjKK95YA16QNcUDeYFA9sT4qv2LrE%2Bfz3CzeqUAS0Uz86oQAAAABJRU5ErkJggg%3D%3D)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAGFBMVEX%2F%2F%2F%2F%2FX0b6vrn6v7r%2Bwr3%2FX0X%2FXkT%2FYEfA0FutAAAAAXRSTlMAQObYZgAAAAFvck5UAc%2Bid5oAAABvSURBVCjPpZFLDoAwCET5Ve5%2FY22mkhaLMZENKS8wUyD6E8yboiiA6lpXM0VO5AY28ojWR6CjpzaLSojNJo5VMD2fdgXzmd25UchdAE7YO4FDWYFnUI162VVlN3%2FQo7NaCZzYZonz2hMoD1Wf9nucAaUBuSTbLk8AAAAASUVORK5CYII%3D)
![Genie Code](https://img.shields.io/badge/Genie_Code-1B3139?logo=data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAMAAADXqc3KAAAAElBMVEX%2F%2F%2F%2F%2FXkX%2FX0b%2FYEf6v7r9wbybda%2B9AAAAAXRSTlMAQObYZgAAAF5JREFUKM%2FNkFEOgDAIQ6HA%2Fa8soC4Y2TL%2F7A%2FkdSsEop%2BIJxzSO4C0DjsXcB%2BF2ZCrqvZbFa6pu7FheGsupSxWPyTK15UPw8KogyP%2BTHnyusCbr24b6o%2Fo4i9RuzoAg%2BABjmebNh0AAAAASUVORK5CYII%3D)

A Lakeflow Spark Declarative Pipeline that tracks the patient journey:
patient and condition files land in a Unity Catalog volume, flow through
bronze → silver → gold with data quality expectations and SCD Type 2 patient
history, and a job publishes a data quality report after every run. Everything
deploys with a single command as a Declarative Automation Bundle.

The sample data is [Synthea](https://synthetichealth.github.io/synthea/)
synthetic EHR data (Massachusetts): 23,461 patients and 1.22 M conditions. No
real patient information is involved.

## Install into a workspace

Prerequisites: the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
signed in to the target workspace (`databricks auth login --host <workspace-url> --profile <PROFILE>`),
serverless compute enabled, and permission to create a catalog (or a catalog you can create schemas in).

```bash
git clone https://github.com/pablordoricaw/databricks-workshop-patient-journey.git
cd databricks-workshop-patient-journey
./init.sh --profile <PROFILE>
```

`init.sh` checks the CLI login, creates the `clinical_data` catalog if it is missing, deploys
the bundle (5 schemas, a landing volume, the pipeline and the job), uploads the sample data to the
volume and runs the job. It is safe to re-run.

Then, to show SCD Type 2 history, add the change batch (4 patients who moved) and rerun:

```bash
./init.sh --profile <PROFILE> --load-delta
```

| Option                | Default            | Use                                                            |
| --------------------- | ------------------ | -------------------------------------------------------------- |
| `--catalog NAME`      | `clinical_data`    | Install into another catalog (created if missing)              |
| `--schema-prefix PFX` | none               | Prefix the schemas, e.g. `cdp_`, when the catalog is shared    |
| `--target prod\|dev`  | `prod`             | `dev` = personal copy; schema names get a `dev_<user>_` prefix |
| `--viewer-group NAME` | `users` (everyone) | Workspace group that gets read-only access (see below)         |
| `--no-run`            |                    | Deploy and upload only                                         |
| `--dry-run`           |                    | Print the plan without calling Databricks                      |

Options are remembered per target, so later runs and plain `databricks bundle ...` commands reuse them.

Into a shared catalog you cannot create catalogs in:

```bash
./init.sh --profile <PROFILE> --catalog <existing_catalog> --schema-prefix cdp_
```

## Who can see what

Every deploy grants the viewer group (default `users`, i.e. every workspace user) **read-only** access,
declared in `databricks.yml` so redeploys keep it:

| Object                                                                       | Viewer group                            | Deploying user |
| ---------------------------------------------------------------------------- | --------------------------------------- | -------------- |
| Bundle folder: the code under `files/`, the report notebook under `reports/` | CAN_READ (open, not edit or run)        | CAN_MANAGE     |
| Pipeline (graph, updates, event log)                                         | CAN_VIEW                                | CAN_MANAGE     |
| Job (runs, task output incl. the rendered report)                            | CAN_VIEW                                | CAN_MANAGE     |
| Tables and the landing volume                                                | not shared (needs Unity Catalog grants) | owner          |

`init.sh` prints the levels the workspace actually has after each deploy.

Remove everything the bundle created (the catalog itself is kept):

```bash
./teardown.sh --profile <PROFILE>
```

## What gets deployed

```
<catalog>
├── raw      volume landing/  patients/  conditions/  reports/
├── bronze   patients_bronze, conditions_bronze          streaming tables, raw strings + _metadata
├── silver   patients_silver, conditions_silver          typed, validated (expectations)
│            patients_scd2                               SCD Type 2 history (APPLY CHANGES)
├── gold     patients_conditions                         current patients × conditions, age at refresh
│            active_conditions_summary                   active conditions of living patients, by city
└── logs     event_log_patient_journey           pipeline event log
```

Job `patient_journey_tracking_job`:

1. `patient_journey_tracking_pipeline` runs the pipeline update (serverless).
2. `data_quality_report` (runs even when the update fails) reads the event log and produces the
   report (rows written and dropped per table, results per expectation, recommendations) twice:
   - `reports/latest.html` in the landing volume (styled HTML, plus one file per update);
   - the notebook `reports/data_quality_report_latest` in the bundle folder: the same report as
     Markdown cells, so anyone with read access opens it and reads it without running anything.
     It is overwritten on every run, links to the job run, and ends with a cell that loads the
     styled HTML from the volume (for users who can run notebooks and read the volume).

Data quality rules: `valid_patient_id`, `valid_gender` and `valid_condition_description` drop rows;
`valid_birthdate`, `valid_lifespan` and `valid_start_date` only record. The sample data has 8 patients
with `Male`/`Female` instead of `M`/`F`, so the first report shows 8 rows dropped by `valid_gender`.

## Workshop lab (70–200 participants, no admin rights)

`lab/` turns the same pipeline into a hands-on lab: each participant clones one notebook and runs it
step by step, as themselves, under a unique random Indian-city lab name (`pune_bronze`,
`pune_patient_journey_pipeline`, ...). An admin prepares the workspace once with `lab/admin_setup.py`.
See [lab/README.md](lab/README.md) and the participant guide [docs/LAB_GUIDE.md](docs/LAB_GUIDE.md).

## Repository layout

```
databricks.yml                    bundle: variables (catalog, schema_prefix), targets prod/dev
resources/storage.yml             schemas + landing volume
resources/*.pipeline.yml          pipeline (SQL parameters: landing_path, bronze/silver/gold_schema)
resources/*.job.yml               job: pipeline task → data quality report
src/pipeline/transformations/     01 bronze, 02 silver, 03 gold (SQL)
src/pipeline/explorations/        ad-hoc event log queries (SQL notebook)
src/notebooks/                    data_quality_report notebook + dq_report.py (SQL, HTML, Markdown)
data/                             sample data, gzip CSV (patients, conditions, patients_delta)
init.sh, teardown.sh              install / remove
lab/                              workshop lab: participant notebook, helpers, 100 cities, admin setup
scripts/test.sh                   offline tests
scripts/expected_counts.py        expected row counts for a run, computed from data/
docs/ANALYSIS.md                  code review of the source pipeline and what was changed
```

## Tests

```bash
./scripts/test.sh            # offline: report rendering, bundle consistency, data contract, init dry run
python3 scripts/expected_counts.py   # numbers a live run should match
```

On the Databricks network, set `PIP_INDEX_URL=https://pypi-proxy.dev.databricks.com/simple/` first.

## Background

Adapted from a Databricks HLS data-engineering workshop pipeline. [docs/ANALYSIS.md](docs/ANALYSIS.md)
lists what the original did, the defects found, and every change made for this version.
