# Analysis of the source pipeline, and what changed

**Source:** Google Drive folder `clinical-data-pipeline`: a git checkout of a Databricks HLS
data-engineering workshop repository (branch `feature_dev` @ `e419185`, 4 commits, Mar–Aug 2025).
This repository starts from that snapshot with the names changed and every fix below applied.

**Naming:** the source used the workshop author's personal prefix and catalogs. This version drops
the prefix and takes everything workspace-specific from variables:

| Source | Now |
|---|---|
| `<author>_patient_journey_tracking_pipeline` | `patient_journey_tracking_pipeline` (+ job `patient_journey_tracking_job`) |
| the author's workshop catalog, plus a second personal catalog for the volume | one catalog, variable `catalog`, default `clinical_data` |
| bundle `clinical_data_pipeiline` (typo) | `clinical_data_pipeline` |
| Azure workspace host, author's user folder and email | none: profile chosen at install, paths from `${workspace.current_user.userName}` |

## 1. What the pipeline does

```
landing volume (CSV)          bronze (streaming)         silver (streaming)                 gold (materialized views)
patients/   ──read_files──▶  patients_bronze   ──▶  patients_silver ──APPLY CHANGES──▶ patients_scd2 ─┐
conditions/ ──read_files──▶  conditions_bronze ──▶  conditions_silver ──────────────────────────────┴─▶ patients_conditions
                                                                                                         active_conditions_summary
job: pipeline update ──▶ notebook: data quality report from the pipeline event log
```

- **Data:** Synthea synthetic EHR (Massachusetts): 23,461 patients in 8 files, 1,222,410
  conditions in 8 files (297 distinct descriptions), and a 4-row "change batch" of patients who
  moved, meant to be dropped in later to show SCD Type 2 history.
- **Bronze:** Auto Loader (`read_files`) streaming tables, all columns as strings, plus
  `ingestion_time` and `_metadata`.
- **Silver:** typed columns and expectations (`valid_patient_id`, `valid_gender` drop rows);
  `patients_scd2` keeps patient history with `APPLY CHANGES … STORED AS SCD TYPE 2`.
- **Gold:** current patients (open SCD2 rows) joined to conditions, and a summary of active
  conditions by city with patient count and average age.
- **Job:** runs the pipeline, then a notebook that turns the event log into an HTML data
  quality report.

The design is sound for a workshop: medallion layers, expectations, SCD2 and event-log
reporting are the right building blocks. The problems are in portability and in a handful of
rules that make the gold numbers wrong.

## 2. Findings

Severity: **Blocker** = the bundle cannot be deployed or run anywhere else; **High** = wrong
results; **Medium** = misleading or fragile; **Low** = housekeeping.

### Deployment and portability

| # | Sev. | Finding | Fix |
|---|---|---|---|
| D1 | Blocker | The job's pipeline task hard-codes `pipeline_id: 3ac55658-…`, a pipeline in the author's workspace. Deployed anywhere else, the job points at a pipeline that does not exist. | `${resources.pipelines.patient_journey.id}` |
| D2 | Blocker | The notebook task points at `../src/02_External_Notification_Task.py`, which does not exist. The notebook is `notebook/02_External_Notification_Task.ipynb`, outside the bundle folder, so the bundle cannot ship it. | Bundle moved to the repo root; notebook at `src/notebooks/data_quality_report.py` |
| D3 | Blocker | The pipeline's `libraries` glob and `root_path` are absolute paths in the author's workspace home folder. The bundle never deploys its own SQL; the pipeline runs whatever sits in that folder. | Bundle-relative `../src/pipeline/...` |
| D4 | Blocker | Both targets hard-code an Azure workspace host; the prod target hard-codes the author's root path and permissions. | No host (profile picks the workspace); `${workspace.current_user.userName}` |
| D5 | Blocker | The SQL reads `/Volumes/<author>/clinical_trials/landing/...`, a different catalog from the one the pipeline writes to. The repo's data folder is `patient`, the SQL reads `patients`. | `${landing_path}` from the pipeline configuration; folders aligned |
| D6 | Blocker | Nothing creates the catalog, the 4 schemas, the volume or the event log schema, and nothing uploads the data: all manual workshop steps. | Bundle creates the schemas and volume; `init.sh` creates the catalog and uploads the data |
| D7 | Low | `development: true` hard-coded (production mode rejects it), `channel: PREVIEW`, unused `simplejson` dependency, `photon: true` (implied by serverless). | Removed / `CURRENT` |
| D8 | Low | 188 MB of uncompressed CSV in git. | gzip (65 MB); Auto Loader reads `.csv.gz` directly |

### Data and pipeline logic

| # | Sev. | Finding | Fix |
|---|---|---|---|
| L1 | High | `gold.active_conditions_summary` filters `c.is_active = TRUE`, but `is_active` is the string `'Active'`/`'Resolved'`. `'Active'` does not cast to a boolean, so the filter never matches: the headline gold table is **empty** (or the refresh fails with `CAST_INVALID_INPUT` under ANSI mode). Expected with the fix: 26,471 rows. | `is_active BOOLEAN` + `condition_status` label |
| L2 | High | The repo's last upload replaced patient file `part-00007` (commits `c6306c6` deleted the original, `e419185` added the new one). Compared with the deleted original, the new file was re-saved by a spreadsheet: every date became `M/d/yy` (birth dates on all 2,932 rows, all 459 death dates), coordinates were rounded to 8 decimals, and a trailing `.0` was dropped from `FIPS` and the amount columns (`25027.0` → `25027`). The only intended change is 8 gender values (`M` → `Male`, …) that demonstrate the `valid_gender` drop. `CAST('7/31/39' AS DATE)` is NULL, so **2,924 patients (12.5%) had no birth date or age** (or the update fails under ANSI). | File restored from the repository history, keeping only the 8 gender edits (dates verified identical to the original) |
| L3 | High | Two-digit years cannot be repaired by a rule: measured against the original file, "20yy, or 19yy when that is in the future" gets **134 of 2,932** birth dates wrong by a century, and adding "born before died" still leaves 34. | Base data restored (L2). The 4-row change batch is still `M/d/yy` (a realistic second feed); the SQL parses both layouts and `valid_lifespan` records impossible results. Tests check all 4 change-batch dates against the base records. |
| L4 | High | `age = CAST(DATEDIFF(CURRENT_DATE(), birthdate) / 365 AS INT)` in a **streaming** table: computed once at ingestion and never updated. It ignores the death date, so the 3,460 deceased patients get their age as if alive (+23.7 years on average, 182 of them over 110). The `/365` drift makes 562 of 19,993 living patients one year too old today. | Age computed in the gold views at every refresh, `FLOOR(MONTHS_BETWEEN(COALESCE(deathdate, CURRENT_DATE()), birthdate) / 12)`; silver keeps `deathdate` |
| L5 | High | The active-conditions summary includes deceased patients: an open-ended condition of a patient who died counts as "active" (all 3,460 deceased patients). | Summary restricted to living patients; `patients_conditions` has `is_deceased` |
| L6 | Medium | Silver drops the SNOMED `CODE` and the encounter, and 297 descriptions mix clinical disorders with social findings. Among living patients' active rows, findings (90,784, e.g. "Full-time employment (finding)") outnumber disorders (45,665), and none of the top 5 summary rows is a disorder (education, medication review, employment, stress, obesity). | Silver keeps `condition_code`, `encounter_id` and `condition_category` (the SNOMED semantic tag), so gold can filter `condition_category = 'disorder'` |
| L7 | Medium | `AVG(p.age)` averages joined rows while `patient_count` counts distinct patients, so a patient with repeated open rows for one condition weighs more. No such pairs in this sample (0), but it is latent. | Summary averages over distinct patients |
| L8 | Medium | SCD2 is sequenced by `current_timestamp()` at ingestion. Rows that arrive in the same micro-batch share a sequence value, so the change batch must arrive in a later update than the base file it supersedes. | Kept; `init.sh` loads the change batch as a separate step (`--load-delta`) |
| L9 | Low | `patients_silver` selects columns in a different order (`city, state, age`) from its declared schema (`age, city, state`). | Order aligned |
| L10 | Low | `ORDER BY` inside a materialized view definition does not order reads. | Removed |

### Data quality report notebook

| # | Sev. | Finding | Fix |
|---|---|---|---|
| R1 | High | Output rows are `SUM`med over flow-progress events but dropped rows use `MAX`. Event-log metrics are per batch (the Databricks event log examples sum them), so drops are under-reported whenever a table takes more than one batch. The failure rate also divides by written rows instead of rows seen. | `SUM` for both; rate = dropped / (written + dropped) |
| R2 | Medium | The task runs only on `ALL_SUCCESS`. A failed table fails the pipeline task, so the report's "table processing failed" branch can never run. | `run_if: ALL_DONE`; the report also shows the update state |
| R3 | Medium | "External notification" displays HTML in the notebook only; nothing is saved or sent. `MAX(expectations_array)` keeps one arbitrary batch's expectation results, and they are never shown. | Report saved to the volume (`reports/latest.html` + one file per update); per-expectation table |
| R4 | Medium | The event log table name is derived by convention from the catalog name, and the catalog is interpolated into SQL text; values go into the HTML unescaped. | Event log passed in by the bundle as `IDENTIFIER(:event_log)`; HTML escaped |
| R5 | Low | `final_status` can be NULL and renders as "None"; Azure/AWS email options are described but not implemented. | `-`; notifications left to the job's own email/webhook settings |

### Housekeeping

- README claims "HVR integration"; nothing in the code uses HVR. (An HVR or Fivetran feed could
  land files in the same volume.) The pipeline README was template boilerplate.
- The exploration notebook hard-coded the event log and filtered to today's date only; it now
  takes a widget and reads the latest update.

### Found on the first live install (fixed)

| # | Finding | Fix |
|---|---|---|
| F1 | `databricks fs cp` does not create folders inside a volume, so the first upload failed with `no such directory: …/landing/patients`. | `init.sh` runs `fs mkdir` for each folder first |
| F2 | The report showed 0 rows written for `patients_scd2`: Auto CDC / `APPLY CHANGES` flows report their rows as `num_upserted_rows`, not `num_output_rows`. | Written = output + upserted |
| F3 | `--load-delta` skipped the deploy, so code fixes made after the first install never reached the workspace. | Every run deploys (a no-op when nothing changed) |

## 3. Deliberately unchanged

- `valid_gender` still **drops** the 8 `Male`/`Female` rows: that is the workshop's data quality
  demo, and the first report shows it (8 dropped, failure rate 0.03%). Mapping them to `M`/`F`
  in silver would keep those patients; it is a one-line change if wanted.
- Table names, layers and the SCD2 design stay as they were, so the workshop material still maps
  onto this version.

## 4. Expected results of a run

From `python3 scripts/expected_counts.py` (plain Python over `data/`, same rules as the SQL):

| Table | Initial run | After `--load-delta` |
|---|---|---|
| bronze.patients_bronze | 23,461 | 23,465 |
| bronze.conditions_bronze | 1,222,410 | 1,222,410 |
| silver.patients_silver | 23,453 (8 dropped by `valid_gender`) | 23,457 |
| silver.patients_scd2 | 23,453 rows, all current | 23,457 rows, 23,453 current, 4 closed |
| silver.conditions_silver | 1,222,410 (228,607 active) | same |
| gold.patients_conditions | 1,221,626 | same |
| gold.active_conditions_summary | 26,471 | same |

Expectations: `valid_birthdate` and `valid_lifespan` 0 failures; 3,460 deceased patients.

## 5. Verification status

- **Offline:** `./scripts/test.sh`, 48 tests: report metric rules, HTML and the Markdown notebook
  (escaping, failed and empty updates, CDC upserts, the no-new-data note); viewer permissions; bundle consistency (no ids, hosts or users; every `${…}` in the SQL
  is configured; notebook and SQL paths resolve; event log name matches the job); data contract
  (columns, date rule, counts, the restored file, change-batch dates against base records);
  `init.sh` dry-run plans; a leak check for other customer names, people and workspace hosts.
- **Live (2026-11-30, a Databricks workspace on AWS, serverless, workspace admin):**
  `bundle validate --strict` OK; `./init.sh` created the catalog, deployed 10 resources, uploaded
  16 files and ran the job (pipeline update + report) to SUCCESS in about 2 minutes. All 12
  checked counts matched section 4 exactly (patients 23,461 → 23,453 after `valid_gender`,
  conditions 1,222,410 with 228,607 active, 0 missing birth dates, 0 lifespan violations, 3,460
  deceased, `patients_conditions` 1,221,626, `active_conditions_summary` 26,471). The report
  listed all 7 tables COMPLETED and `valid_gender` 8 failed, every other expectation 0.
  `./init.sh --load-delta` then ran to SUCCESS: 23,457 SCD2 rows, 23,453 current, 4 closed; each
  of the 4 patients has its old city closed and the new one current, the `M/d/yy` dates parsed to
  the same dates as the base records, and gold shows the new cities. The three issues in F1–F3
  were found and fixed during this run.
- **Live, sharing and report notebook (same day):** a default deploy gave group `users` CAN_READ
  on the bundle folder (inherited by every code file and by the published report notebook) and
  CAN_VIEW on the pipeline and the job; `init.sh` printed the same levels. The job published
  `reports/data_quality_report_latest` (Markdown cells, run link, HTML load cell) on each run.

## 6. Suggested next steps

- Move the SCD2 flow from the legacy `APPLY CHANGES INTO` to `CREATE FLOW … AS AUTO CDC INTO`
  (same semantics). Keep the flow name `patients_scd2` so an existing deployment keeps its
  checkpoint, and check it on a fresh install first.
- For an orthopaedic audience, the relevant conditions are already in the data: active among living patients
  are osteoarthritis of the knee (868), osteoporosis (758), osteoarthritis of the hip (350). A gold
  view filtered on those would be a natural addition.
- Send the report through the job's email or webhook notifications if it should reach people.
