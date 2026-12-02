# Databricks notebook source
# Helpers for the patient journey lab. The participant notebook loads them with %run.
#
# Every participant gets a unique lab name: a random popular Indian city (pune, kochi, ...), with a
# number once all 100 are taken (pune_2). The name is claimed by creating the participant's first
# schema, <name>_raw: Unity Catalog refuses a second schema with the same name, so two people can
# never get the same name, even when they click at the same moment. Everything else the
# participant creates starts with the name, so 200 people can share one workspace and catalog.
#
# All calls run as the signed-in participant, through the REST API (stable across SDK versions).

import html
import os
import random
import shutil
import time

LAB_MARKER = "patient-journey-lab"
LAYERS = ("raw", "bronze", "silver", "gold", "logs")
MAX_CLAIM_ATTEMPTS = 2000
TERMINAL_RUN_STATES = ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")


class LabError(Exception):
    pass


def is_already_exists(err: Exception) -> bool:
    code = str(getattr(err, "error_code", "") or "")
    return code in ("SCHEMA_ALREADY_EXISTS", "RESOURCE_ALREADY_EXISTS", "ALREADY_EXISTS") or "already exists" in str(err).lower()


def is_not_found(err: Exception) -> bool:
    code = str(getattr(err, "error_code", "") or "")
    return code in ("RESOURCE_DOES_NOT_EXIST", "NOT_FOUND", "SCHEMA_DOES_NOT_EXIST") or "does not exist" in str(err).lower()


def candidate_names(slugs, rng):
    """All 100 cities in random order, then pune_2, kochi_2, ... in random order, then _3, ..."""
    n = 1
    while True:
        batch = list(slugs) if n == 1 else [f"{s}_{n}" for s in slugs]
        rng.shuffle(batch)
        yield from batch
        n += 1


def names_for(prefix: str, me: str, catalog: str) -> dict:
    folder = f"/Workspace/Users/{me}/{prefix}_patient_journey"
    n = {
        "prefix": prefix,
        "catalog": catalog,
        "folder": folder,
        "reports_folder": f"{folder}/reports",
        "report_notebook": f"{prefix}_data_quality_report",
        "pipeline": f"{prefix}_patient_journey_pipeline",
        "job": f"{prefix}_patient_journey_job",
        "event_log_name": f"event_log_{prefix}_patient_journey",
    }
    for layer in LAYERS:
        n[layer] = f"{prefix}_{layer}"
    n["landing"] = f"/Volumes/{catalog}/{n['raw']}/landing"
    n["event_log_table"] = f"{catalog}.{n['logs']}.{n['event_log_name']}"
    return n


class Lab:
    def __init__(self, w, catalog: str, lab_home: str, spark=None, log=print, rng=None, cities=None):
        self.w = w
        self.catalog = catalog
        self.lab_home = lab_home.rstrip("/")
        self.spark = spark
        self.log = log
        self.rng = rng or random.SystemRandom()
        self._cities = cities
        self.me = self.api("GET", "/api/2.0/preview/scim/v2/Me")["userName"]
        self.host = w.config.host.rstrip("/")
        self.n = None  # names, set by start()

    # -- plumbing ------------------------------------------------------------------------------
    def api(self, method, path, body=None, query=None):
        return self.w.api_client.do(method, path, body=body, query=query) or {}

    def shared(self, part: str) -> str:
        return f"{self.catalog}.lab_shared.{part}"

    def cities(self):
        if self._cities is None:
            rows = self.spark.sql(f"SELECT slug FROM {self.shared('indian_cities')} ORDER BY slug").collect()
            self._cities = [r["slug"] for r in rows]
        return self._cities

    def _need_start(self):
        if not self.n:
            raise LabError("Run the 'Get your lab name' cell first (lab.start()).")
        return self.n

    def t(self, layer: str, table: str) -> str:
        """Full name of one of your tables, e.g. lab.t('gold', 'active_conditions_summary')."""
        n = self._need_start()
        return f"{self.catalog}.{n[layer]}.{table}"

    # -- step 2: your lab name -----------------------------------------------------------------
    def my_existing_name(self):
        token = None
        while True:
            q = {"catalog_name": self.catalog, "max_results": 1000}
            if token:
                q["page_token"] = token
            page = self.api("GET", "/api/2.1/unity-catalog/schemas", query=q)
            for s in page.get("schemas", []):
                if (
                    s.get("name", "").endswith("_raw")
                    and s.get("owner") == self.me
                    and (s.get("comment") or "").startswith(LAB_MARKER)
                ):
                    return s["name"][: -len("_raw")]
            token = page.get("next_page_token")
            if not token:
                return None

    def claim_name(self):
        tried = 0
        for candidate in candidate_names(self.cities(), self.rng):
            tried += 1
            if tried > MAX_CLAIM_ATTEMPTS:
                break
            try:
                self.api(
                    "POST",
                    "/api/2.1/unity-catalog/schemas",
                    body={
                        "name": f"{candidate}_raw",
                        "catalog_name": self.catalog,
                        "comment": f"{LAB_MARKER}: landing zone of {self.me}",
                    },
                )
                return candidate, tried
            except Exception as err:  # noqa: BLE001 - classified below
                if is_already_exists(err):
                    continue
                raise LabError(f"Could not create your first schema in catalog {self.catalog}: {err}") from err
        raise LabError("No free lab name found; ask the instructor.")

    def start(self):
        existing = self.my_existing_name()
        if existing:
            prefix, how = existing, "welcome back: you already have this lab name"
        else:
            prefix, tried = self.claim_name()
            how = f"new lab name claimed (attempt {tried})"
        self.n = names_for(prefix, self.me, self.catalog)
        self.log(f"Your lab name: {prefix}  ({how})")
        return self.n

    def banner(self) -> str:
        n = self._need_start()
        city = n["prefix"].replace("_", " ").title()
        rows = "".join(
            f"<tr><td style='padding:2px 12px 2px 0;color:#666'>{html.escape(k)}</td><td><code>{html.escape(v)}</code></td></tr>"
            for k, v in [
                ("Schemas", ", ".join(n[layer] for layer in LAYERS)),
                ("Landing volume", n["landing"]),
                ("Your folder", n["folder"]),
                ("Pipeline", n["pipeline"]),
                ("Job", n["job"]),
                ("Report notebook", f"{n['reports_folder']}/{n['report_notebook']}"),
            ]
        )
        return (
            "<div style='font-family:Arial,sans-serif;border-left:6px solid #ffb500;padding:12px 16px;background:#fff8e5'>"
            f"<div style='font-size:13px;color:#666'>Your lab name</div>"
            f"<div style='font-size:34px;font-weight:bold;color:#1f1f1f'>{html.escape(city)} "
            f"<span style='font-size:18px;color:#666'>({html.escape(n['prefix'])})</span></div>"
            f"<table style='margin-top:8px;font-size:13px'>{rows}</table></div>"
        )

    # -- step 3: schemas and landing volume ----------------------------------------------------
    def create_storage(self):
        n = self._need_start()
        created = []
        for layer in LAYERS[1:]:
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
    def copy_sample_data(self, include_delta=False, shared_volume=None, landing=None):
        n = self._need_start()
        shared_volume = shared_volume or f"/Volumes/{self.catalog}/lab_shared/sample_data"
        landing = landing or n["landing"]
        pairs = [("patients_delta", "patients")] if include_delta else [("patients", "patients"), ("conditions", "conditions")]
        copied = skipped = 0
        for src_sub, dst_sub in pairs:
            src, dst = f"{shared_volume}/{src_sub}", f"{landing}/{dst_sub}"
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

    # -- step 5: pipeline code -----------------------------------------------------------------
    def _object_id(self, path):
        return self.api("GET", "/api/2.0/workspace/get-status", query={"path": path}).get("object_id")

    def _copy_tree(self, src, dst):
        self.api("POST", "/api/2.0/workspace/mkdirs", body={"path": dst})
        copied = []
        for o in self.api("GET", "/api/2.0/workspace/list", query={"path": src}).get("objects", []):
            name = o["path"].rsplit("/", 1)[1]
            if o["object_type"] == "DIRECTORY":
                copied += self._copy_tree(o["path"], f"{dst}/{name}")
                continue
            content = self.api("GET", "/api/2.0/workspace/export", query={"path": o["path"], "format": "SOURCE"})["content"]
            body = {"path": f"{dst}/{name}", "content": content, "overwrite": True}
            if o["object_type"] == "NOTEBOOK":
                body.update(format="SOURCE", language=o.get("language", "PYTHON"))
            else:
                body.update(format="AUTO")
            self.api("POST", "/api/2.0/workspace/import", body=body)
            copied.append(f"{dst}/{name}")
        return copied

    def copy_code(self):
        n = self._need_start()
        copied = self._copy_tree(f"{self.lab_home}/code", n["folder"])
        self.log(f"{len(copied)} code file(s) copied to {n['folder']}")
        return copied

    # -- step 6: pipeline and job --------------------------------------------------------------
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
            "root_path": n["folder"],
            "libraries": [{"glob": {"include": f"{n['folder']}/transformations/**"}}],
            "configuration": {
                "landing_path": n["landing"],
                "bronze_schema": n["bronze"],
                "silver_schema": n["silver"],
                "gold_schema": n["gold"],
            },
            "event_log": {"catalog": self.catalog, "schema": n["logs"], "name": n["event_log_name"]},
            "tags": {"lab": LAB_MARKER, "lab_name": n["prefix"]},
        }

    def job_spec(self, pipeline_id):
        n = self._need_start()
        return {
            "name": n["job"],
            "max_concurrent_runs": 1,
            "queue": {"enabled": True},
            "performance_target": "PERFORMANCE_OPTIMIZED",
            "tags": {"lab": LAB_MARKER, "lab_name": n["prefix"]},
            "tasks": [
                {"task_key": "patient_journey_tracking_pipeline", "pipeline_task": {"pipeline_id": pipeline_id}},
                {
                    "task_key": "data_quality_report",
                    "depends_on": [{"task_key": "patient_journey_tracking_pipeline"}],
                    "run_if": "ALL_DONE",
                    "notebook_task": {
                        "notebook_path": f"{n['folder']}/data_quality_report",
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
        folder_id = self._object_id(n["folder"]) if n else None
        if folder_id:
            out["Your folder (code)"] = f"{self.host}/browse/folders/{folder_id}"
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

    # -- step 7: run the job -------------------------------------------------------------------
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
            tasks = ", ".join(
                f"{t['task_key']}: {t.get('state', {}).get('result_state') or t.get('state', {}).get('life_cycle_state', '?')}"
                for t in run.get("tasks", [])
            )
            now = (state.get("life_cycle_state"), tasks)
            if now != last:
                self.log(f"[{waited // 60:02d}:{waited % 60:02d}] {state.get('life_cycle_state')}  {tasks}")
                last = now
            if state.get("life_cycle_state") in TERMINAL_RUN_STATES:
                result = state.get("result_state") or state.get("life_cycle_state")
                self.log(f"Finished: {result}")
                return {"run_id": run_id, "result": result, "url": url}
            if waited >= timeout_seconds:
                raise LabError(f"Still running after {timeout_seconds // 60} min; follow it at {url}")
            sleep(poll_seconds)
            waited += poll_seconds

    # -- steps 8-10: results -------------------------------------------------------------------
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
            raise LabError("No report yet: run the job first (step 7).")
        with open(path, encoding="utf-8") as fh:
            return fh.read()

    def report_notebook_link(self):
        n = self._need_start()
        oid = self._object_id(f"{n['reports_folder']}/{n['report_notebook']}")
        return f"{self.host}/editor/notebooks/{oid}" if oid else None

    def load_change_batch(self):
        return self.copy_sample_data(include_delta=True)

    def patient_history(self):
        scd2 = self.t("silver", "patients_scd2")
        return self.spark.sql(
            f"""SELECT patient_id, full_name, city, __START_AT AS valid_from, __END_AT AS valid_to,
                       __END_AT IS NULL AS is_current
                FROM {scd2}
                WHERE patient_id IN (SELECT patient_id FROM {scd2} WHERE __END_AT IS NOT NULL)
                ORDER BY patient_id, __START_AT"""
        )

    # -- step 11: clean up ---------------------------------------------------------------------
    def cleanup(self, confirm=False):
        n = self._need_start()
        if not confirm:
            self.log("Nothing deleted. Set I_AM_SURE = True in this cell and run it again to delete your lab.")
            return []
        done = []
        job_id = self.find_job()
        if job_id:
            self.api("POST", "/api/2.2/jobs/delete", body={"job_id": job_id})
            done.append(f"job {n['job']}")
        pipeline_id = self.find_pipeline()
        if pipeline_id:
            self.api("DELETE", f"/api/2.0/pipelines/{pipeline_id}")
            done.append(f"pipeline {n['pipeline']}")
        for layer in reversed(LAYERS):
            try:
                self.api("DELETE", f"/api/2.1/unity-catalog/schemas/{self.catalog}.{n[layer]}", query={"force": "true"})
                done.append(f"schema {n[layer]}")
            except Exception as err:  # noqa: BLE001
                if not is_not_found(err):
                    raise
        try:
            self.api("POST", "/api/2.0/workspace/delete", body={"path": n["folder"], "recursive": True})
            done.append(f"folder {n['folder']}")
        except Exception as err:  # noqa: BLE001
            if not is_not_found(err):
                raise
        self.log("Deleted: " + ", ".join(done))
        return done
