# Databricks notebook source
# Helpers for the patient journey lab. The participant notebook loads them with %run.
#
# Everything a participant creates (the lab objects) starts with their user prefix: their full email
# made safe for object names (jane.doe@acme.com -> jane_doe_acme_com), so participants never collide,
# even in a shared lab catalog. The pipeline and job use the files in the participant's lab folder
# where they are: nothing is copied except the sample data, into the participant's landing volume.
#
# All calls run as the signed-in participant, through the REST API (stable across SDK versions).

import html
import os
import re
import shutil
import time

LAB_MARKER = "patient-journey-lab"
LAYERS = ("raw", "bronze", "silver", "gold", "logs")
TERMINAL_RUN_STATES = ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")
PIPELINE_CODE = "src/pipeline/transformations"  # in the lab folder


def _task_result(task: dict) -> str:
    """A job run task's result, or its life cycle state if it has no result (it never ran or is running)."""
    state = task.get("state", {})
    return state.get("result_state") or state.get("life_cycle_state", "?")


class LabError(Exception):
    pass


# -- lab.check(): each layer's row counts and exercises --------------------------------------------

# The tables lab.check() counts, layer by layer. Bronze and silver are streaming tables, gold materialized views.
CHECKED_TABLES = (
    ("bronze", "patients_bronze"), ("bronze", "conditions_bronze"),
    ("silver", "patients_silver"), ("silver", "conditions_silver"), ("silver", "patients_scd2"),
    ("gold", "patients_conditions"), ("gold", "active_conditions_summary"),
)
STREAMING_LAYERS = ("bronze", "silver")

# What the completed pipeline gives on the sample data. tests/test_data_contract.py checks these against
# scripts/expected_counts.py, which computes them from the files in data/.
EXPECTED_COUNTS = {
    "before_change_batch": {
        "patients_bronze": 23_461, "conditions_bronze": 1_222_410,
        "patients_silver": 23_453, "conditions_silver": 1_222_410, "patients_scd2": 23_453,
        "patients_conditions": 1_221_626, "active_conditions_summary": 26_471,
    },
    "after_change_batch": {
        "patients_bronze": 23_465, "conditions_bronze": 1_222_410,
        "patients_silver": 23_457, "conditions_silver": 1_222_410, "patients_scd2": 23_457,
        "patients_conditions": 1_221_626, "active_conditions_summary": 26_471,
    },
}

_FILES_HINT = ("does raw_csv read every file in its folder of the landing volume, and has the job run since the files were copied "
               "(Step 4, and Step 9 for the change batch)?")
_SCD2_HINT = "is the AUTO CDC flow from patients_silver declared, keyed by patient_id, sequenced by file_time and stored as SCD Type 2?"
_SUMMARY_HINT = ("does it keep only the active conditions of living patients, and count each patient once per condition and "
                 "city?")
_WARN_ONLY_HINT = "is an expectation dropping rows that it should only warn about (expect)?"
# The hint for each table: (too many rows, too few rows).
CHECK_HINTS = {
    "patients_bronze": (_FILES_HINT, _FILES_HINT),
    "conditions_bronze": (_FILES_HINT, _FILES_HINT),
    "patients_silver": ("is valid_gender dropping the patients that fail it (expect_or_drop)? A warning (expect) keeps them.",
                        _WARN_ONLY_HINT),
    "conditions_silver": ("are the drop expectations (expect_or_drop) in place?", _WARN_ONLY_HINT),
    "patients_scd2": (_SCD2_HINT, _SCD2_HINT),
    "patients_conditions": ("does it join only the current patients (__END_AT IS NULL) to their conditions?",
                            "does it join the current patients (__END_AT IS NULL) to all their conditions?"),
    "active_conditions_summary": (_SUMMARY_HINT, _SUMMARY_HINT),
}
# Safe after the change batch too: the patient history is sequenced by when each file arrived (file_time), which a full
# refresh reads again from the files, so the change batch still comes after the base files.
_REFRESH_NOTE = ("After you fix a streaming table, run lab.run_job(full_refresh=True): a normal run only reads new files, "
                 "so it leaves the rows already there as they were.")


# The exercises a row count can't see.
# The expectations of each silver table in the completed pipeline. A warning (expect) never changes a row count, so
# lab.check() compares these with the ones your pipeline declares in its event log. tests/test_lab.py checks them against
# the solutions.
EXPECTED_EXPECTATIONS = {
    "patients_silver": ("valid_patient_id", "valid_gender", "valid_birthdate", "valid_lifespan"),
    "conditions_silver": ("valid_patient_id", "valid_condition_description", "valid_start_date"),
}
EXPECTATION_HINTS = {
    "valid_lifespan": "is there a warning (expect) about a death date before the birth date? Then run the job.",
}
_GIVEN_EXPECTATION_HINT = "is it still declared as in the code you were given? Then run the job."
_GIVEN_EXPECTATIONS_HINT = "are they still declared as in the code you were given? Then run the job."
_START_TIMES_HINT = ("does patients_silver take file_time from when the patient's file arrived "
                     "(_metadata.file_modification_time), not from ingestion_time?")


# The expectations each table declares, from its dataset_definition event. An update logs one for every dataset when it
# plans, even if it then processes no rows. The latest update that planned, not just the latest: an update that failed
# to plan has none, and would make every expectation look missing. Takes the event log as :event_log.
DECLARED_EXPECTATIONS_SQL = """
WITH latest_update AS (
  SELECT origin.update_id AS update_id
  FROM IDENTIFIER(:event_log)
  WHERE event_type = 'dataset_definition'
  ORDER BY timestamp DESC
  LIMIT 1
),
defined AS (
  SELECT
    origin.dataset_name AS dataset,
    EXPLODE(FROM_JSON(details:dataset_definition.expectations, 'ARRAY<STRUCT<name: STRING, action: STRING>>')) AS e
  FROM IDENTIFIER(:event_log)
  WHERE event_type = 'dataset_definition'
    AND origin.update_id IN (SELECT update_id FROM latest_update)
)
SELECT DISTINCT dataset, e.name AS expectation
FROM defined
"""


def _counts_problem(tables, counts, expected):
    layer_of = {table: layer for layer, table in CHECKED_TABLES}
    for table in tables:
        n, want = counts.get(table), expected[table]
        if n is None:
            return f"{table} doesn't exist yet: run the job."
        if n != want:
            problem = f"{table} has {n:,} rows, expected {want:,}: {CHECK_HINTS[table][0 if n > want else 1]}"
            return problem + (" " + _REFRESH_NOTE if layer_of[table] in STREAMING_LAYERS else "")
    return None


def _expectations_problem(expectations):
    for table, wanted in EXPECTED_EXPECTATIONS.items():
        missing = sorted(set(wanted) - set(expectations.get(table, ())))
        if missing:
            if len(missing) > 1:
                return f"{table} doesn't have the expectations {', '.join(missing)}: {_GIVEN_EXPECTATIONS_HINT}"
            return f"{table} doesn't have the expectation {missing[0]}: " + EXPECTATION_HINTS.get(missing[0], _GIVEN_EXPECTATION_HINT)
    return None


def _start_times_problem(start_times, file_times):
    stray = sorted(set(start_times) - set(file_times))
    if stray:
        shown = ", ".join(str(t) for t in stray[:3]) + (", ..." if len(stray) > 3 else "")
        return (f"patients_scd2 has versions that start at a time no patient file arrived ({shown}): "
                f"{_START_TIMES_HINT} {_REFRESH_NOTE}")
    return None


def check_layers(counts: dict, change_batch_loaded: bool, *, expectations: dict, start_times, file_times) -> list:
    """One line per layer: OK, its first problem (with a hint), or not checked until an earlier layer is right.

    A layer's row counts come first, then its exercises that leave the counts as they are (silver checks the
    history's start times before its row count):
    - counts: {table in CHECKED_TABLES: row count, or None if it doesn't exist}
    - expectations: {silver table: the expectation names your pipeline declares}, as in EXPECTED_EXPECTATIONS
    - start_times: the distinct __START_AT of patients_scd2, each of which must be in
    - file_times: the distinct modification times of the patient files (patients_bronze's _metadata)"""
    expected = EXPECTED_COUNTS["after_change_batch" if change_batch_loaded else "before_change_batch"]
    tables_of = {layer: [t for l, t in CHECKED_TABLES if l == layer] for layer, _ in CHECKED_TABLES}
    # Silver checks the history's start times before its row count. After the change batch, a full refresh with the
    # file_time stub reads every file at once, so the changed patients lose their old version too, and the start times
    # show why: the history isn't ordered by when each file arrived.
    history = ["patients_scd2"]
    checks_of = {"silver": (
        lambda: _counts_problem([t for t in tables_of["silver"] if t not in history], counts, expected),
        lambda: _expectations_problem(expectations),
        lambda: _start_times_problem(start_times, file_times),
        lambda: _counts_problem(history, counts, expected),
    )}
    lines, failed = [], None
    for layer, tables in tables_of.items():
        if failed:
            lines.append(f"{layer}: not checked until {failed} is right")
            continue
        layer_checks = checks_of.get(layer) or (lambda: _counts_problem(tables, counts, expected),)
        problem = next((p for p in (c() for c in layer_checks) if p), None)
        if problem:
            lines.append(f"{layer}: {problem}")
            failed = layer
        else:
            lines.append(f"{layer}: OK")
    return lines


def is_already_exists(err: Exception) -> bool:
    code = str(getattr(err, "error_code", "") or "")
    return code in ("SCHEMA_ALREADY_EXISTS", "RESOURCE_ALREADY_EXISTS", "ALREADY_EXISTS") or "already exists" in str(err).lower()


def is_not_found(err: Exception) -> bool:
    code = str(getattr(err, "error_code", "") or "")
    return code in ("RESOURCE_DOES_NOT_EXIST", "NOT_FOUND", "SCHEMA_DOES_NOT_EXIST") or "does not exist" in str(err).lower()


def user_prefix(email: str) -> str:
    """The participant's full email made safe for object names: jane.doe@acme.com -> jane_doe_acme_com."""
    return re.sub(r"[^a-z0-9]", "_", email.lower())


def lab_tags(prefix: str) -> dict:
    """The tags on a participant's pipeline and job, which cleanup finds them by."""
    return {"lab": LAB_MARKER, "user_prefix": prefix}


def is_lab_object_of(tags, creator: str, email: str) -> bool:
    """Whether a pipeline or job is this participant's lab object: it carries their lab tags and they created it
    (tags can be copied, the creator can't). Kept free of the Lab class so the custom Vocareum session end can share it."""
    wanted = lab_tags(user_prefix(email))
    return all((tags or {}).get(k) == v for k, v in wanted.items()) and (creator or "").lower() == email.lower()


def default_catalog(w, current_catalog: str) -> str:
    """The Vocareum user catalog (the email with @ and . as _) if it exists, otherwise the current catalog."""
    me = w.api_client.do("GET", "/api/2.0/preview/scim/v2/Me")["userName"]
    vocareum = me.replace("@", "_").replace(".", "_")
    try:
        w.api_client.do("GET", f"/api/2.1/unity-catalog/catalogs/{vocareum}")
    except Exception:  # noqa: BLE001 - missing or not ours: the participant can still change the widget
        return current_catalog
    return vocareum


def lab_folder_from(notebook_path: str) -> str:
    """The lab folder, as an absolute /Workspace path, from the path of a notebook in its lab/ folder."""
    path = notebook_path if notebook_path.startswith("/Workspace/") else f"/Workspace{notebook_path}"
    return path.rsplit("/", 2)[0]


def names_for(prefix: str, me: str, catalog: str, lab_folder: str) -> dict:
    base = f"{prefix}_patient_journey"
    n = {
        "prefix": prefix,
        "catalog": catalog,
        "lab_folder": lab_folder,
        "reports_folder": f"/Workspace/Users/{me}/{base}_reports",
        "report_notebook": f"{prefix}_data_quality_report",
        "pipeline": f"{base}_pipeline",
        "job": f"{base}_job",
        "event_log_name": "event_log_patient_journey",
    }
    for layer in LAYERS:
        n[layer] = f"{base}_{layer}"
    n["landing"] = f"/Volumes/{catalog}/{n['raw']}/landing"
    n["event_log_table"] = f"{catalog}.{n['logs']}.{n['event_log_name']}"
    return n


class Lab:
    def __init__(self, w, catalog: str, lab_folder: str, spark=None, log=print):
        self.w = w
        self.catalog = catalog
        self.lab_folder = lab_folder.rstrip("/")
        self.spark = spark
        self.log = log
        self.me = self.api("GET", "/api/2.0/preview/scim/v2/Me")["userName"]
        self.host = w.config.host.rstrip("/")
        self.n = None  # names, set by start()

    # -- plumbing ------------------------------------------------------------------------------
    def api(self, method, path, body=None, query=None):
        return self.w.api_client.do(method, path, body=body, query=query) or {}

    def _need_start(self):
        if not self.n:
            raise LabError("Run the 'See your names' cell (step 2) first (lab.start()).")
        return self.n

    def t(self, layer: str, table: str) -> str:
        """Full name of one of your tables, e.g. lab.t('gold', 'active_conditions_summary')."""
        n = self._need_start()
        return f"{self.catalog}.{n[layer]}.{table}"

    # -- step 2: your names ------------------------------------------------------------------
    def start(self):
        prefix = user_prefix(self.me)
        self.n = names_for(prefix, self.me, self.catalog, self.lab_folder)
        self.log(f"Your user prefix: {prefix}  (catalog {self.catalog})")
        return self.n

    def banner(self) -> str:
        n = self._need_start()
        rows = "".join(
            f"<tr><td style='padding:2px 12px 2px 0;color:#666'>{html.escape(k)}</td><td><code>{html.escape(v)}</code></td></tr>"
            for k, v in [
                ("Schemas", ", ".join(n[layer] for layer in LAYERS)),
                ("Landing volume", n["landing"]),
                ("Catalog", n["catalog"]),
                ("Lab folder", n["lab_folder"]),
                ("Pipeline", n["pipeline"]),
                ("Job", n["job"]),
                ("Report notebook", f"{n['reports_folder']}/{n['report_notebook']}"),
            ]
        )
        return (
            "<div style='font-family:Arial,sans-serif;border-left:6px solid #ffb500;padding:12px 16px;background:#fff8e5'>"
            f"<div style='font-size:13px;color:#666'>Your user prefix</div>"
            f"<div style='font-size:24px;font-weight:bold;color:#1f1f1f'><code>{html.escape(n['prefix'])}</code></div>"
            f"<table style='margin-top:8px;font-size:13px'>{rows}</table></div>"
        )

    # -- step 3: schemas and landing volume ----------------------------------------------------
    def create_storage(self):
        n = self._need_start()
        created = []
        for layer in LAYERS:
            try:
                self.api(
                    "POST",
                    "/api/2.1/unity-catalog/schemas",
                    body={"name": n[layer], "catalog_name": self.catalog, "comment": f"{LAB_MARKER}: {layer} layer of {self.me}"},
                )
                created.append(n[layer])
            except Exception as err:  # noqa: BLE001
                if not is_already_exists(err):
                    raise
        try:
            self.api(
                "POST",
                "/api/2.1/unity-catalog/volumes",
                body={"catalog_name": self.catalog, "schema_name": n["raw"], "name": "landing", "volume_type": "MANAGED",
                      "comment": f"{LAB_MARKER}: source files and reports"},
            )
            created.append(f"{n['raw']}.landing (volume)")
        except Exception as err:  # noqa: BLE001
            if not is_already_exists(err):
                raise
        self.log("Created: " + (", ".join(created) if created else "nothing new (already there)"))
        return [(layer, f"{self.catalog}.{n[layer]}", f"{self.host}/explore/data/{self.catalog}/{n[layer]}") for layer in LAYERS]

    # -- step 4: sample data -------------------------------------------------------------------
    def copy_sample_data(self, include_delta=False, landing=None):
        """Copy the sample data from the lab folder into your landing volume; the change batch only on request."""
        n = self._need_start()
        source = f"{self.lab_folder}/data"
        landing = landing or n["landing"]
        pairs = [("patients_delta", "patients")] if include_delta else [("patients", "patients"), ("conditions", "conditions")]
        copied = skipped = 0
        for src_sub, dst_sub in pairs:
            src, dst = f"{source}/{src_sub}", f"{landing}/{dst_sub}"
            os.makedirs(dst, exist_ok=True)
            for name in sorted(os.listdir(src)):
                if not name.endswith(".csv.gz"):
                    continue
                target = f"{dst}/{name}"
                if os.path.exists(target) and os.path.getsize(target) == os.path.getsize(f"{src}/{name}"):
                    skipped += 1
                    continue
                # copyfile, not copy2: the copy must get the time it landed. The patient history is ordered by each
                # file's modification time, so the change batch has to be later than the base files.
                shutil.copyfile(f"{src}/{name}", target)
                copied += 1
        self.log(f"{copied} file(s) copied, {skipped} already there -> {landing}")
        return {"copied": copied, "skipped": skipped}

    def _object_id(self, path):
        return self.api("GET", "/api/2.0/workspace/get-status", query={"path": path}).get("object_id")

    # -- step 5: pipeline and job --------------------------------------------------------------
    def pipeline_spec(self):
        n = self._need_start()
        return {
            "name": n["pipeline"],
            "catalog": self.catalog,
            "schema": n["bronze"],
            "serverless": True,
            "channel": "CURRENT",
            "continuous": False,
            "development": False,
            "root_path": f"{self.lab_folder}/src/pipeline",
            # The pipeline code: the skeleton in the lab folder, which the participant completes.
            "libraries": [{"glob": {"include": f"{self.lab_folder}/{PIPELINE_CODE}/**"}}],
            "configuration": {
                "landing_path": n["landing"],
                "bronze_schema": n["bronze"],
                "silver_schema": n["silver"],
                "gold_schema": n["gold"],
            },
            "event_log": {"catalog": self.catalog, "schema": n["logs"], "name": n["event_log_name"]},
            "tags": lab_tags(n["prefix"]),
        }

    def job_spec(self, pipeline_id):
        n = self._need_start()
        return {
            "name": n["job"],
            "max_concurrent_runs": 1,
            "queue": {"enabled": True},
            "performance_target": "PERFORMANCE_OPTIMIZED",
            "tags": lab_tags(n["prefix"]),
            "tasks": [
                {"task_key": "patient_journey_tracking_pipeline", "pipeline_task": {"pipeline_id": pipeline_id}},
                {
                    "task_key": "data_quality_report",
                    "depends_on": [{"task_key": "patient_journey_tracking_pipeline"}],
                    "run_if": "ALL_DONE",
                    "notebook_task": {
                        "notebook_path": f"{self.lab_folder}/src/notebooks/data_quality_report",
                        "source": "WORKSPACE",
                        "base_parameters": {
                            "catalog": self.catalog,
                            "event_log_table": n["event_log_table"],
                            "report_dir": f"{n['landing']}/reports",
                            "report_notebook_dir": n["reports_folder"],
                            "report_name": n["report_notebook"],
                            "job_id": "{{job.id}}",
                            "run_id": "{{job.run_id}}",
                        },
                    },
                },
            ],
        }

    def find_pipeline(self):
        n = self._need_start()
        page = self.api("GET", "/api/2.0/pipelines", query={"filter": f"name LIKE '{n['pipeline']}'", "max_results": 100})
        mine = [p for p in page.get("statuses", []) if p.get("name") == n["pipeline"] and p.get("creator_user_name") == self.me]
        return mine[0]["pipeline_id"] if mine else None

    def find_job(self):
        n = self._need_start()
        page = self.api("GET", "/api/2.2/jobs/list", query={"name": n["job"], "limit": 100})
        mine = [j for j in page.get("jobs", []) if j.get("creator_user_name") == self.me]
        return mine[0]["job_id"] if mine else None

    def create_pipeline_and_job(self):
        spec = self.pipeline_spec()
        pipeline_id = self.find_pipeline()
        if pipeline_id:
            self.api("PUT", f"/api/2.0/pipelines/{pipeline_id}", body={**spec, "id": pipeline_id})
            self.log(f"Pipeline updated: {spec['name']}")
        else:
            pipeline_id = self.api("POST", "/api/2.0/pipelines", body=spec)["pipeline_id"]
            self.log(f"Pipeline created: {spec['name']}")
        job = self.job_spec(pipeline_id)
        job_id = self.find_job()
        if job_id:
            self.api("POST", "/api/2.2/jobs/reset", body={"job_id": job_id, "new_settings": job})
            self.log(f"Job updated: {job['name']}")
        else:
            job_id = self.api("POST", "/api/2.2/jobs/create", body=job)["job_id"]
            self.log(f"Job created: {job['name']}")
        return {"pipeline_id": pipeline_id, "job_id": job_id, **self.links(pipeline_id, job_id)}

    def links(self, pipeline_id=None, job_id=None):
        n = self._need_start()
        pipeline_id = pipeline_id or self.find_pipeline()
        job_id = job_id or self.find_job()
        out = {}
        folder_id = self._object_id(f"{self.lab_folder}/{PIPELINE_CODE}")
        if folder_id:
            out["Pipeline code (in your lab folder)"] = f"{self.host}/browse/folders/{folder_id}"
        if pipeline_id:
            out["Pipeline"] = f"{self.host}/pipelines/{pipeline_id}"
        if job_id:
            out["Job"] = f"{self.host}/jobs/{job_id}"
        out["Your tables (Catalog Explorer)"] = f"{self.host}/explore/data/{self.catalog}/{n['gold']}"
        return out

    @staticmethod
    def links_html(links: dict) -> str:
        return "<ul style='font-family:Arial,sans-serif;font-size:14px'>" + "".join(
            f"<li><a href='{html.escape(u)}' target='_blank'>{html.escape(k)}</a></li>" for k, u in links.items()
        ) + "</ul>"

    # -- step 6: run the job -------------------------------------------------------------------
    def run_job(self, full_refresh=False, poll_seconds=15, timeout_seconds=3600, sleep=time.sleep):
        """Run your job and wait for it. full_refresh=True rebuilds every table from all the files in your landing
        volume, which a fix to a streaming table (bronze, silver) needs to reach the rows it already has."""
        job_id = self.find_job()
        if not job_id:
            raise LabError("No job yet: run the 'Create your pipeline and job' cell first.")
        body = {"job_id": job_id, **({"pipeline_params": {"full_refresh": True}} if full_refresh else {})}
        run_id = self.api("POST", "/api/2.2/jobs/run-now", body=body)["run_id"]
        url = f"{self.host}/jobs/{job_id}/runs/{run_id}"
        self.log(f"Job run started: {url}")
        last, waited = None, 0
        while True:
            run = self.api("GET", "/api/2.2/jobs/runs/get", query={"run_id": run_id})
            state = run.get("state", {})
            tasks = ", ".join(f"{t['task_key']}: {_task_result(t)}" for t in run.get("tasks", []))
            now = (state.get("life_cycle_state"), tasks)
            if now != last:
                self.log(f"[{waited // 60:02d}:{waited % 60:02d}] {state.get('life_cycle_state')}  {tasks}")
                last = now
            if state.get("life_cycle_state") in TERMINAL_RUN_STATES:
                result = state.get("result_state") or state.get("life_cycle_state")
                self.log(f"Finished: {result}")
                if result != "SUCCESS":
                    # Only a SUCCESS run means every task succeeded. The report task runs even after a
                    # pipeline failure (run_if ALL_DONE), and then Jobs calls the run SUCCESS_WITH_FAILURES.
                    failed_tasks = [
                        f"{t['task_key']} {_task_result(t)}" for t in run.get("tasks", []) if _task_result(t) != "SUCCESS"
                    ]
                    raise LabError(
                        f"The job run did not succeed ({result}"
                        + (f": {', '.join(failed_tasks)}" if failed_tasks else "")
                        + f"). Open the run to see why: {url}"
                    )
                return {"run_id": run_id, "result": result, "url": url}
            if waited >= timeout_seconds:
                raise LabError(f"Still running after {timeout_seconds // 60} min; follow it at {url}")
            sleep(poll_seconds)
            waited += poll_seconds

    # -- steps 7-9: results --------------------------------------------------------------------
    def layer_counts(self):
        sql = " UNION ALL ".join(
            f"SELECT '{layer}' AS layer, '{table}' AS table_name, COUNT(*) AS row_count FROM {self.t(layer, table)}"
            for layer, table in CHECKED_TABLES
        )
        return self.spark.sql(sql)

    @staticmethod
    def _unless_missing(read, default):
        """read(), or default if the table it reads doesn't exist yet."""
        try:
            return read()
        except Exception as err:  # noqa: BLE001
            if "TABLE_OR_VIEW_NOT_FOUND" in str(err):
                return default
            raise

    def _row_count(self, layer, table):
        """The table's row count, or None if it doesn't exist yet."""
        return self._unless_missing(lambda: self.spark.table(self.t(layer, table)).count(), None)

    def change_batch_loaded(self, landing=None):
        """Whether the change batch (Step 9) is in your landing volume."""
        landing = landing or self._need_start()["landing"]
        names = [name for name in os.listdir(f"{self.lab_folder}/data/patients_delta") if name.endswith(".csv.gz")]
        return any(os.path.exists(f"{landing}/patients/{name}") for name in names)

    def _distinct(self, layer, table, column):
        """The distinct values of one column of one of your tables, or none if the table doesn't exist yet."""
        return self._unless_missing(
            lambda: {row[0] for row in self.spark.table(self.t(layer, table)).select(column).distinct().collect()}, set())

    def declared_expectations(self):
        """{table: expectation names} your pipeline declared in the latest update that planned, from its event log."""
        args = {"event_log": self._need_start()["event_log_table"]}
        rows = self._unless_missing(lambda: self.spark.sql(DECLARED_EXPECTATIONS_SQL, args=args).collect(), [])
        found = {}
        for dataset, name in rows:
            found.setdefault(dataset.split(".")[-1].strip("`"), set()).add(name)
        return found

    def check(self, landing=None):
        """Check each layer's row counts against the completed pipeline's, then the exercises the counts can't see, and
        name the first problem."""
        counts = {table: self._row_count(layer, table) for layer, table in CHECKED_TABLES}
        lines = check_layers(
            counts, self.change_batch_loaded(landing),
            expectations=self.declared_expectations(),
            start_times=self._distinct("silver", "patients_scd2", "__START_AT"),
            file_times=self._distinct("bronze", "patients_bronze", "_metadata.file_modification_time"),
        )
        for line in lines:
            self.log(line)
        return lines

    def report_html(self):
        n = self._need_start()
        path = f"{n['landing']}/reports/latest.html"
        if not os.path.exists(path):
            raise LabError("No report yet: run the job first (step 6).")
        with open(path, encoding="utf-8") as fh:
            return fh.read()

    def report_notebook_link(self):
        n = self._need_start()
        oid = self._object_id(f"{n['reports_folder']}/{n['report_notebook']}")
        return f"{self.host}/editor/notebooks/{oid}" if oid else None

    def load_change_batch(self, landing=None):
        return self.copy_sample_data(include_delta=True, landing=landing)

    def patient_history(self):
        scd2 = self.t("silver", "patients_scd2")
        return self.spark.sql(
            f"""SELECT patient_id, full_name, city, __START_AT AS valid_from, __END_AT AS valid_to,
                       __END_AT IS NULL AS is_current
                FROM {scd2}
                WHERE patient_id IN (SELECT patient_id FROM {scd2} WHERE __END_AT IS NOT NULL)
                ORDER BY patient_id, __START_AT"""
        )

    # -- step 10: clean up ----------------------------------------------------------------------
    def _pages(self, path, key, query):
        query = dict(query)
        while True:
            page = self.api("GET", path, query=query)
            yield from page.get(key) or []
            if not page.get("next_page_token"):
                return
            query["page_token"] = page["next_page_token"]

    def my_lab_pipelines(self):
        """(id, name) of every pipeline that is your lab object (see is_lab_object_of), whatever its name."""
        for status in self._pages("/api/2.0/pipelines", "statuses", {"max_results": 100}):
            if (status.get("creator_user_name") or "").lower() != self.me.lower():
                continue  # the list has no tags: only get the pipelines you created
            try:
                p = self.api("GET", f"/api/2.0/pipelines/{status['pipeline_id']}")
            except Exception as err:  # noqa: BLE001
                if is_not_found(err):
                    continue  # deleted since the list
                raise
            if is_lab_object_of(p.get("spec", {}).get("tags"), p.get("creator_user_name"), self.me):
                yield status["pipeline_id"], p.get("name") or status.get("name")

    def my_lab_jobs(self):
        """(id, name) of every job that is your lab object (see is_lab_object_of), whatever its name."""
        for job in self._pages("/api/2.2/jobs/list", "jobs", {"limit": 100}):
            settings = job.get("settings", {})
            if is_lab_object_of(settings.get("tags"), job.get("creator_user_name"), self.me):
                yield job["job_id"], settings.get("name")

    def _delete_if_present(self, method, path, body=None, query=None):
        """Delete one object; False if it was already gone."""
        try:
            self.api(method, path, body=body, query=query)
            return True
        except Exception as err:  # noqa: BLE001
            if is_not_found(err):
                return False
            raise

    def _owns_schema(self, schema):
        """Whether you own the schema. Two emails can share a user prefix (jane.doe@ and jane_doe@), so a schema
        with your name may belong to someone else."""
        try:
            owner = self.api("GET", f"/api/2.1/unity-catalog/schemas/{self.catalog}.{schema}").get("owner") or ""
        except Exception as err:  # noqa: BLE001
            if is_not_found(err):
                return False
            raise
        if owner.lower() != self.me.lower():
            self.log(f"Kept schema {schema}: it belongs to {owner}, not you.")
            return False
        return True

    def cleanup(self, confirm=False):
        """Delete exactly your lab objects: your jobs and pipelines, your schemas (with their tables and landing
        volume, if you own them) and your reports folder. Never your lab folder. Safe to run again."""
        n = self._need_start()
        if not confirm:
            self.log("Nothing deleted. Set I_AM_SURE = True in this cell and run it again to delete your lab.")
            return []
        done = []
        for job_id, name in list(self.my_lab_jobs()):
            if self._delete_if_present("POST", "/api/2.2/jobs/delete", body={"job_id": job_id}):
                done.append(f"job {name}")
        for pipeline_id, name in list(self.my_lab_pipelines()):
            if self._delete_if_present("DELETE", f"/api/2.0/pipelines/{pipeline_id}"):
                done.append(f"pipeline {name}")
        for layer in reversed(LAYERS):
            if not self._owns_schema(n[layer]):
                continue
            if self._delete_if_present("DELETE", f"/api/2.1/unity-catalog/schemas/{self.catalog}.{n[layer]}", query={"force": "true"}):
                done.append(f"schema {n[layer]}")
        if self._delete_if_present("POST", "/api/2.0/workspace/delete", body={"path": n["reports_folder"], "recursive": True}):
            done.append(f"folder {n['reports_folder']}")
        self.log("Deleted: " + (", ".join(done) if done else "nothing (already gone)"))
        return done
