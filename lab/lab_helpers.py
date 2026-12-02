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
PIPELINE_CODE = "solutions/src/pipeline/transformations"  # in the lab folder


def _task_result(task: dict) -> str:
    """A job run task's result, or its life cycle state if it has no result (it never ran or is running)."""
    state = task.get("state", {})
    return state.get("result_state") or state.get("life_cycle_state", "?")


class LabError(Exception):
    pass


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
            # The pipeline code: the solution files in the lab folder, until the skeleton generated from them exists (#5).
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
    def run_job(self, poll_seconds=15, timeout_seconds=3600, sleep=time.sleep):
        job_id = self.find_job()
        if not job_id:
            raise LabError("No job yet: run the 'Create your pipeline and job' cell first.")
        run_id = self.api("POST", "/api/2.2/jobs/run-now", body={"job_id": job_id})["run_id"]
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
        tables = [
            ("bronze", "patients_bronze"), ("bronze", "conditions_bronze"),
            ("silver", "patients_silver"), ("silver", "conditions_silver"), ("silver", "patients_scd2"),
            ("gold", "patients_conditions"), ("gold", "active_conditions_summary"),
        ]
        sql = " UNION ALL ".join(
            f"SELECT '{layer}' AS layer, '{table}' AS table_name, COUNT(*) AS row_count FROM {self.t(layer, table)}"
            for layer, table in tables
        )
        return self.spark.sql(sql)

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
