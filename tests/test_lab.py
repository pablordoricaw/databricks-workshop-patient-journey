"""Workshop lab: unique lab names, per-participant names, specs, copy and cleanup (offline)."""

import random
import re
import sys
import threading

import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "lab"))
import admin_setup  # noqa: E402
import lab_helpers as lh  # noqa: E402
from cities import CITIES  # noqa: E402

SLUGS = [c[0] for c in CITIES]


class ApiError(Exception):
    def __init__(self, code, msg=""):
        super().__init__(msg or code)
        self.error_code = code


class FakeUC:
    """Just enough of the workspace REST API for the lab, with atomic schema creation."""

    def __init__(self):
        self.schemas = {}  # name -> {"owner", "comment"}
        self.lock = threading.Lock()
        self.calls = []

    def client(self, me):
        uc = self

        class Api:
            def do(self, method, path, body=None, query=None):
                uc.calls.append((me, method, path))
                if path == "/api/2.0/preview/scim/v2/Me":
                    return {"userName": me}
                if path == "/api/2.1/unity-catalog/schemas" and method == "GET":
                    return {"schemas": [{"name": k, **v} for k, v in uc.schemas.items()]}
                if path == "/api/2.1/unity-catalog/schemas" and method == "POST":
                    with uc.lock:
                        if body["name"] in uc.schemas:
                            raise ApiError("SCHEMA_ALREADY_EXISTS", f"Schema '{body['name']}' already exists")
                        uc.schemas[body["name"]] = {"owner": me, "comment": body.get("comment")}
                    return {}
                if path == "/api/2.1/unity-catalog/volumes":
                    return {}
                if path.startswith("/api/2.1/unity-catalog/schemas/") and method == "DELETE":
                    name = path.rsplit(".", 1)[1]
                    if name not in uc.schemas:
                        raise ApiError("SCHEMA_DOES_NOT_EXIST", "does not exist")
                    del uc.schemas[name]
                    return {}
                return {}

        class Cfg:
            host = "https://ws.example/"

        class W:
            api_client = Api()
            config = Cfg()

        return W()


def lab_for(uc, me, seed=0):
    return lh.Lab(uc.client(me), "patient_journey_workshop", "/Workspace/Users/admin/lab", log=lambda *_: None,
                  rng=random.Random(seed), cities=SLUGS)


def test_city_list_is_100_unique_identifiers():
    assert len(CITIES) == 100 == len(set(SLUGS)) == len({c[1] for c in CITIES})
    assert all(re.fullmatch(r"[a-z]+", s) for s in SLUGS)


def test_candidates_use_every_city_before_numbering():
    gen = lh.candidate_names(SLUGS, random.Random(1))
    first, second = [next(gen) for _ in range(100)], [next(gen) for _ in range(100)]
    assert sorted(first) == sorted(SLUGS)
    assert sorted(second) == sorted(f"{s}_2" for s in SLUGS)


def test_every_name_starts_with_the_lab_name():
    n = lh.names_for("pune", "a@lab.example", "patient_journey_workshop")
    assert [n[layer] for layer in lh.LAYERS] == ["pune_raw", "pune_bronze", "pune_silver", "pune_gold", "pune_logs"]
    for key in ("pipeline", "job", "report_notebook", "event_log_name"):
        assert n[key].startswith("pune_") or n[key].startswith("event_log_pune_")
    assert n["folder"] == "/Workspace/Users/a@lab.example/pune_patient_journey"
    assert n["landing"] == "/Volumes/patient_journey_workshop/pune_raw/landing"
    assert n["event_log_table"] == "patient_journey_workshop.pune_logs.event_log_pune_patient_journey"


def test_200_participants_at_once_all_get_different_names():
    uc = FakeUC()
    results, errors = {}, []

    def join(i):
        try:
            lab = lab_for(uc, f"user{i}@lab.example", seed=i % 7)  # same seeds -> forced collisions
            results[i] = lab.start()["prefix"]
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=join, args=(i,)) for i in range(200)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    names = list(results.values())
    assert len(names) == 200 == len(set(names))
    assert sum("_" not in n for n in names) == 100  # all 100 cities used, then numbered
    assert all(n.split("_")[0] in SLUGS for n in names)


def test_returning_participant_gets_the_same_name_back():
    uc = FakeUC()
    first = lab_for(uc, "a@lab.example", seed=3).start()["prefix"]
    again = lab_for(uc, "a@lab.example", seed=99).start()["prefix"]
    assert again == first
    other = lab_for(uc, "b@lab.example", seed=3).start()["prefix"]
    assert other != first  # same random order, but the name is taken


def test_a_schema_without_the_lab_marker_or_of_someone_else_is_not_reused():
    uc = FakeUC()
    uc.schemas["kochi_raw"] = {"owner": "a@lab.example", "comment": "my own experiment"}
    uc.schemas["pune_raw"] = {"owner": "someone@lab.example", "comment": lh.LAB_MARKER + ": x"}
    lab = lab_for(uc, "a@lab.example")
    assert lab.my_existing_name() is None
    assert lab.start()["prefix"] not in ("kochi", "pune")


def test_permission_error_is_explained():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")

    def deny(method, path, body=None, query=None):
        if method == "POST":
            raise ApiError("PERMISSION_DENIED", "User does not have CREATE SCHEMA on Catalog 'patient_journey_workshop'")
        return {"schemas": []}

    lab.w.api_client.do = deny
    with pytest.raises(lh.LabError, match="Could not create your first schema"):
        lab.start()


def test_create_storage_is_idempotent():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    lab.create_storage()
    lab.create_storage()
    mine = sorted(k for k, v in uc.schemas.items() if v["owner"] == "a@lab.example")
    assert mine == sorted(lab.n[layer] for layer in lh.LAYERS)


def test_copy_sample_data_base_then_change_batch(tmp_path):
    shared = tmp_path / "shared"
    for sub, count in (("patients", 8), ("conditions", 8), ("patients_delta", 1)):
        (shared / sub).mkdir(parents=True)
        for i in range(count):
            (shared / sub / f"{sub}-{i:05d}.csv.gz").write_bytes(b"x" * (i + 1))
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    landing = tmp_path / "landing"
    assert lab.copy_sample_data(shared_volume=str(shared), landing=str(landing)) == {"copied": 16, "skipped": 0}
    assert lab.copy_sample_data(shared_volume=str(shared), landing=str(landing)) == {"copied": 0, "skipped": 16}
    assert lab.copy_sample_data(include_delta=True, shared_volume=str(shared), landing=str(landing))["copied"] == 1
    assert sorted(p.name for p in (landing / "patients").iterdir())[-1] == "patients_delta-00000.csv.gz"
    assert not (landing / "patients_delta").exists()


def test_pipeline_spec_matches_the_sql_and_is_namespaced():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    n = lab.start()
    spec = lab.pipeline_spec()
    used = set()
    for p in (ROOT / "src/pipeline/transformations").glob("*.sql"):
        used |= set(re.findall(r"\$\{([A-Za-z_][\w.]*)\}", p.read_text()))
    assert used == set(spec["configuration"])
    assert spec["name"] == n["pipeline"] and spec["serverless"] is True
    assert spec["libraries"][0]["glob"]["include"] == f"{n['folder']}/transformations/**"
    assert all(v.startswith(n["prefix"]) or n["prefix"] in v for v in spec["configuration"].values())
    assert spec["event_log"] == {"catalog": "patient_journey_workshop", "schema": n["logs"], "name": n["event_log_name"]}


def test_job_passes_only_parameters_the_report_notebook_declares():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    job = lab.job_spec("pid-1")
    params = job["tasks"][1]["notebook_task"]["base_parameters"]
    widgets = set(re.findall(r'dbutils\.widgets\.text\("(\w+)"', (ROOT / "src/notebooks/data_quality_report.py").read_text()))
    assert set(params) <= widgets and "report_name" in params
    assert params["report_name"] == lab.n["report_notebook"]
    assert job["tasks"][0]["pipeline_task"]["pipeline_id"] == "pid-1"
    assert job["tasks"][1]["run_if"] == "ALL_DONE" and job["queue"] == {"enabled": True}


def test_run_job_waits_and_reports_the_result():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    states = iter(["QUEUED", "RUNNING", "RUNNING", "TERMINATED"])
    logs = []
    lab.log = logs.append

    def do(method, path, body=None, query=None):
        if path == "/api/2.2/jobs/list":
            return {"jobs": [{"job_id": 7, "creator_user_name": "a@lab.example"}]}
        if path == "/api/2.2/jobs/run-now":
            return {"run_id": 42}
        if path == "/api/2.2/jobs/runs/get":
            s = next(states)
            return {"state": {"life_cycle_state": s, "result_state": "SUCCESS" if s == "TERMINATED" else None}, "tasks": []}
        return {}

    lab.w.api_client.do = do
    out = lab.run_job(poll_seconds=1, sleep=lambda _s: None)
    assert out == {"run_id": 42, "result": "SUCCESS", "url": "https://ws.example/jobs/7/runs/42"}
    assert logs[-1] == "Finished: SUCCESS" and any("QUEUED" in line for line in logs)


def test_cleanup_needs_confirmation_and_removes_only_your_schemas():
    uc = FakeUC()
    a = lab_for(uc, "a@lab.example", seed=1)
    b = lab_for(uc, "b@lab.example", seed=2)
    for lab in (a, b):
        lab.start()
        lab.create_storage()
    assert a.cleanup(confirm=False) == [] and len(uc.schemas) == 10
    done = a.cleanup(confirm=True)
    assert sum(d.startswith("schema ") for d in done) == 5
    assert sorted(uc.schemas) == sorted(b.n[layer] for layer in lh.LAYERS)


def test_participant_notebook_calls_only_existing_helpers_and_is_rendered_fully():
    src = (ROOT / "lab/patient_journey_lab.py").read_text()
    assert src.startswith("# Databricks notebook source")
    run_cells = [c for c in src.split("# COMMAND ----------") if "%run" in c]
    assert len(run_cells) == 1 and run_cells[0].strip() == "# MAGIC %run __LAB_HOME__/lab_helpers"
    for method in set(re.findall(r"\blab\.(\w+)\(", src)) | set(re.findall(r"\bLab\.(\w+)\(", src)):
        assert hasattr(lh.Lab, method), method
    rendered = admin_setup.render_lab_notebook("/Workspace/Users/admin@x/patient_journey_lab", "patient_journey_workshop")
    assert "__LAB_HOME__" not in rendered and "__CATALOG__" not in rendered
    assert "# MAGIC %run /Workspace/Users/admin@x/patient_journey_lab/lab_helpers" in rendered


def test_admin_setup_ships_every_code_file_and_all_cities():
    files = admin_setup.code_files()
    assert all(path.is_file() for _, path, _ in files)
    assert [rel for rel, _, _ in files][-2:] == ["code/data_quality_report", "code/dq_report.py"]
    sql = admin_setup.cities_sql("patient_journey_workshop")
    assert sql.count("('") == 100 and "lab_shared.indian_cities" in sql
