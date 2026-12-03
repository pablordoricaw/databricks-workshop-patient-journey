# Workshop lab: one pipeline per participant, 70–200 people in one workspace

Participants are ordinary workspace users with a browser: no CLI, no admin rights. Each one opens
the lab notebook `patient_journey_lab` in their own **lab folder** (the copy of this repository in
their home folder) and runs it cell by cell. The cells load `lab_helpers` with `%run` and create the
participant's schemas and landing volume through the REST API, as the participant. The participant
writes the pipeline and job definitions in the notebook; the helpers check them, then create the
pipeline and job from them.
The pipeline runs the Python files in the lab folder where they are; only the sample data is copied, into the
participant's landing volume. The step-by-step participant guide is [docs/LAB_GUIDE.md](../docs/LAB_GUIDE.md).

## No collisions

Everything a participant creates starts with their **user prefix**: their email address in lowercase,
with every character outside `a-z` and `0-9` replaced by `_` (`jane.doe@acme.com` → `jane_doe_acme_com`).
Participants never collide, even in a shared catalog. With `<base>` = `<prefix>_patient_journey`:

| Object | Name |
|---|---|
| Schemas | `<base>_raw`, `_bronze`, `_silver`, `_gold`, `_logs` in the lab catalog |
| Landing volume | `<base>_raw.landing` |
| Pipeline / job | `<base>_pipeline` / `<base>_job`, tagged `lab=patient-journey-lab` and `user_prefix=<prefix>` |
| Event log | `<base>_logs.event_log_patient_journey` |
| Report notebook | `/Workspace/Users/<email>/<base>_reports/<prefix>_data_quality_report` |

## The lab catalog

Step 1 of the notebook adds a **catalog** box. It defaults to the participant's Vocareum catalog (the
email with `@` and `.` replaced by `_`) if it exists, otherwise the workspace's current catalog. In a
shared catalog, participants need `USE CATALOG` and `CREATE SCHEMA` on it. They also need serverless
notebooks and permission to create pipelines and jobs (workspace defaults). Participants own what they
create, and nobody gets access to anyone else's schemas.

**Before a session:** run the lab once with a real participant (non-admin) account. The flow was
tested end to end as a workspace admin, which doesn't prove the non-admin permissions.

## Scale

Workspace limits are far above 200 people: 1,000 concurrent pipeline updates, 2,000 concurrent job
task runs. Jobs queue (`queue.enabled`) if a limit is hit. Serverless capacity is governed by the
account's serverless quotas (DBU/hour); if many people start Step 10 at once, runs may wait a few
minutes. One run is about 2 minutes of pipeline time plus the report.

## Clean up

Each participant can delete their own lab objects (notebook Step 14, `I_AM_SURE = True`): the
pipelines and jobs that carry their tags and that they created, the schemas they own (with their
tables and landing volume), and their reports folder. Their lab folder stays.
