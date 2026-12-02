# Workshop lab: one pipeline per participant, 70–200 people in one workspace

Participants are ordinary workspace users with a browser: no CLI, no admin rights, no Git. Each one
clones **one notebook** and runs it cell by cell; the cells deploy the same pipeline, job and report
as `../init.sh`, as the participant. The step-by-step participant guide is [docs/LAB_GUIDE.md](../docs/LAB_GUIDE.md).

## No collisions

Each participant gets a **lab name**: a random city from 100 popular Indian cities (`cities.py`,
also loaded as the table `<catalog>.lab_shared.indian_cities`), then `pune_2`, `pune_3`, ... once all
100 are taken. The name is claimed by creating the participant's first schema `<name>_raw`; Unity
Catalog refuses a duplicate, so two people can never hold the same name, even when they click at
the same moment. A returning participant (restart, re-run) finds the schema they own and gets the
same name back. Everything else starts with the name:

| Object | Name |
|---|---|
| Schemas | `<name>_raw`, `_bronze`, `_silver`, `_gold`, `_logs` in `<catalog>` |
| Landing volume | `<name>_raw.landing` |
| Code folder | `/Workspace/Users/<participant>/<name>_patient_journey` |
| Pipeline / job | `<name>_patient_journey_pipeline` / `<name>_patient_journey_job` |
| Event log | `<name>_logs.event_log_<name>_patient_journey` |
| Report notebook | `<name>_patient_journey/reports/<name>_data_quality_report` |

## Prepare a workspace (admin, once)

```bash
uv run --with databricks-sdk python lab/admin_setup.py --profile <ADMIN_PROFILE> [--catalog patient_journey_workshop] [--dry-run]
```

It creates (safe to re-run): catalog `patient_journey_workshop` with `account users` USE CATALOG + CREATE SCHEMA;
schema `lab_shared` with the read-only volume `sample_data` (the files in `data/`) and the table
`indian_cities`; and the read-only folder `/Workspace/Users/<admin>/patient_journey_lab`
(`patient_journey_lab` to clone, `lab_helpers` loaded with `%run`, `code/` copied per participant).
It prints the two links for the participant guide.

What participants rely on, all granted by the script: USE CATALOG + CREATE SCHEMA on the lab catalog,
USE SCHEMA / READ VOLUME / SELECT on `lab_shared`, CAN_READ on the lab folder, and the workspace
defaults (serverless notebooks, creating jobs and pipelines). Participants own what they create, and
nobody gets access to anyone else's schemas.

**Before the session:** run the guide once with a real lab (non-admin) account. The flow was tested end
to end as an admin (all 11 notebook steps, both job runs, cleanup); the non-admin permissions were
checked by reading every grant back, not by signing in as a lab user.

## Scale

Workspace limits are far above 200 people: 1,000 concurrent pipeline updates, 2,000 concurrent job
task runs. Jobs queue (`queue.enabled`) if a limit is hit. Serverless capacity is governed by the
account's serverless quotas (DBU/hour); if many people start Step 7 at once, runs may wait a few
minutes. One run is about 2 minutes of pipeline time plus the report.

## Clean up

Each participant can delete their own lab (notebook Step 11, `I_AM_SURE = True`). The shared lab
objects are the catalog `patient_journey_workshop` and the admin's lab folder.
