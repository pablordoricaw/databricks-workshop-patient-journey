"""Workshop lab: unique lab names, per-participant names, specs, copy and cleanup (offline)."""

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
        self.catalogs = set()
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
                if path.startswith("/api/2.1/unity-catalog/catalogs/") and method == "GET":
                    name = path.rsplit("/", 1)[1]
                    if name not in uc.catalogs:
                        raise ApiError("CATALOG_DOES_NOT_EXIST", f"Catalog '{name}' does not exist.")
                    return {"name": name}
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


LAB_FOLDER = "/Workspace/Users/{me}/databricks-workshop-patient-journey"


def lab_for(uc, me, lab_folder=None):
    return lh.Lab(uc.client(me), "workshop", lab_folder or LAB_FOLDER.format(me=me), log=lambda *_: None)


def test_city_list_is_100_unique_identifiers():
    assert len(CITIES) == 100 == len(set(SLUGS)) == len({c[1] for c in CITIES})
    assert all(re.fullmatch(r"[a-z]+", s) for s in SLUGS)








def test_every_lab_object_name_starts_with_the_user_prefix():
    n = lh.names_for("jane_doe_acme_com", "jane.doe@acme.com", "workshop", LAB_FOLDER.format(me="jane.doe@acme.com"))
    assert [n[layer] for layer in lh.LAYERS] == [
        f"jane_doe_acme_com_patient_journey_{layer}" for layer in ("raw", "bronze", "silver", "gold", "logs")
    ]
    assert n["pipeline"] == "jane_doe_acme_com_patient_journey_pipeline"
    assert n["job"] == "jane_doe_acme_com_patient_journey_job"
    assert n["report_notebook"] == "jane_doe_acme_com_data_quality_report"
    assert n["landing"] == "/Volumes/workshop/jane_doe_acme_com_patient_journey_raw/landing"
    assert n["event_log_table"].startswith("workshop.jane_doe_acme_com_patient_journey_logs.")


def test_the_report_notebook_is_published_outside_the_lab_folder():
    n = lh.names_for("jane_doe_acme_com", "jane.doe@acme.com", "workshop", LAB_FOLDER.format(me="jane.doe@acme.com"))
    assert n["reports_folder"] == "/Workspace/Users/jane.doe@acme.com/jane_doe_acme_com_patient_journey_reports"
    assert not (n["reports_folder"] + "/").startswith(n["lab_folder"] + "/")


def test_start_names_everything_after_the_signed_in_participant():
    uc = FakeUC()
    n = lab_for(uc, "Jane.Doe+lab@acme.com").start()
    assert n["prefix"] == "jane_doe_lab_acme_com"
    assert n["lab_folder"] == "/Workspace/Users/Jane.Doe+lab@acme.com/databricks-workshop-patient-journey"


def test_create_storage_is_idempotent():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    lab.create_storage()
    lab.create_storage()
    mine = sorted(k for k, v in uc.schemas.items() if v["owner"] == "a@lab.example")
    assert mine == sorted(lab.n[layer] for layer in lh.LAYERS)
    volumes = [(me, m, p) for me, m, p in uc.calls if p == "/api/2.1/unity-catalog/volumes"]
    assert len(volumes) == 2  # asked twice, the second time it already exists


def test_copy_sample_data_reads_the_lab_folder_and_holds_back_the_change_batch(tmp_path):
    lab_folder = tmp_path / "databricks-workshop-patient-journey"
    for sub, count in (("patients", 8), ("conditions", 8), ("patients_delta", 1)):
        (lab_folder / "data" / sub).mkdir(parents=True)
        for i in range(count):
            (lab_folder / "data" / sub / f"{sub}-{i:05d}.csv.gz").write_bytes(b"x" * (i + 1))
    lab = lab_for(FakeUC(), "a@lab.example", lab_folder=str(lab_folder))
    lab.start()
    landing = tmp_path / "landing"
    assert lab.copy_sample_data(landing=str(landing)) == {"copied": 16, "skipped": 0}
    assert sorted(p.name for p in landing.iterdir()) == ["conditions", "patients"]
    assert lab.copy_sample_data(landing=str(landing)) == {"copied": 0, "skipped": 16}
    assert lab.load_change_batch(landing=str(landing))["copied"] == 1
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
    assert spec["root_path"] == f"{n['lab_folder']}/src/pipeline"
    assert spec["libraries"] == [{"glob": {"include": f"{n['lab_folder']}/src/pipeline/transformations/**"}}]
    assert all(v.startswith(n["prefix"]) or n["prefix"] in v for v in spec["configuration"].values())
    assert spec["event_log"] == {"catalog": "workshop", "schema": n["logs"], "name": n["event_log_name"]}
    assert spec["tags"]["lab"] == lh.LAB_MARKER


def test_job_passes_only_parameters_the_report_notebook_declares():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    job = lab.job_spec("pid-1")
    params = job["tasks"][1]["notebook_task"]["base_parameters"]
    widgets = set(re.findall(r'dbutils\.widgets\.text\("(\w+)"', (ROOT / "src/notebooks/data_quality_report.py").read_text()))
    assert set(params) <= widgets and "report_name" in params
    assert params["report_name"] == lab.n["report_notebook"]
    assert params["report_notebook_dir"] == lab.n["reports_folder"]
    assert job["tasks"][1]["notebook_task"]["notebook_path"] == f"{lab.n['lab_folder']}/src/notebooks/data_quality_report"
    assert job["tags"]["lab"] == lh.LAB_MARKER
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
    a = lab_for(uc, "a@lab.example")
    b = lab_for(uc, "b@lab.example")
    for lab in (a, b):
        lab.start()
        lab.create_storage()
    assert a.cleanup(confirm=False) == [] and len(uc.schemas) == 10
    done = a.cleanup(confirm=True)
    assert sum(d.startswith("schema ") for d in done) == 5
    assert sorted(uc.schemas) == sorted(b.n[layer] for layer in lh.LAYERS)
    deleted_paths = [c for c in uc.calls if c[2] == "/api/2.0/workspace/delete"]
    assert deleted_paths and all(me == "a@lab.example" for me, _, _ in deleted_paths)


def test_participant_notebook_calls_only_existing_helpers_and_is_rendered_fully():
    src = (ROOT / "lab/patient_journey_lab.py").read_text()
    assert src.startswith("# Databricks notebook source")
    run_cells = [c for c in src.split("# COMMAND ----------") if "%run" in c]
    assert len(run_cells) == 1 and run_cells[0].strip() == "# MAGIC %run ./lab_helpers"
    for method in set(re.findall(r"\blab\.(\w+)\(", src)) | set(re.findall(r"\bLab\.(\w+)\(", src)):
        assert hasattr(lh.Lab, method), method
    for helper in ("default_catalog", "lab_folder_from"):
        assert f"{helper}(" in src, helper
    assert "__LAB_HOME__" not in src and "__CATALOG__" not in src


def test_admin_setup_ships_every_code_file_and_all_cities():
    files = admin_setup.code_files()
    assert all(path.is_file() for _, path, _ in files)
    assert [rel for rel, _, _ in files][-2:] == ["code/data_quality_report", "code/dq_report.py"]
    sql = admin_setup.cities_sql("patient_journey_workshop")
    assert sql.count("('") == 100 and "lab_shared.indian_cities" in sql


@pytest.mark.parametrize("email, prefix", [
    ("jane.doe@acme.com", "jane_doe_acme_com"),
    ("Jane.Doe@Acme.com", "jane_doe_acme_com"),
    ("jane+lab@acme.com", "jane_lab_acme_com"),
    ("mary-jane.o-neil@my-company.co.uk", "mary_jane_o_neil_my_company_co_uk"),
])
def test_user_prefix_is_the_email_made_safe_for_object_names(email, prefix):
    assert lh.user_prefix(email) == prefix


def test_user_prefix_keeps_the_same_name_at_different_domains_apart():
    assert lh.user_prefix("jane@a.com") != lh.user_prefix("jane@b.com")


def test_catalog_defaults_to_the_vocareum_user_catalog_when_there_is_one():
    uc = FakeUC()
    uc.catalogs = {"labuser12345_vocareum_com", "dbacademy"}
    assert lh.default_catalog(uc.client("labuser12345@vocareum.com"), "dbacademy") == "labuser12345_vocareum_com"


def test_catalog_defaults_to_the_current_catalog_otherwise():
    uc = FakeUC()
    uc.catalogs = {"main"}
    assert lh.default_catalog(uc.client("jane.doe@acme.com"), "main") == "main"


@pytest.mark.parametrize("notebook_path", [
    "/Users/jane.doe@acme.com/databricks-workshop-patient-journey/lab/patient_journey_lab",
    "/Workspace/Users/jane.doe@acme.com/databricks-workshop-patient-journey/lab/patient_journey_lab",
])
def test_lab_folder_is_the_absolute_parent_of_the_lab_notebooks(notebook_path):
    assert lh.lab_folder_from(notebook_path) == "/Workspace/Users/jane.doe@acme.com/databricks-workshop-patient-journey"


def test_lab_folder_is_found_even_if_the_git_folder_was_renamed():
    assert lh.lab_folder_from("/Users/j@a.com/my-fork/lab/patient_journey_lab") == "/Workspace/Users/j@a.com/my-fork"


@pytest.mark.parametrize("notebook", ["lab/patient_journey_lab.py", "lab/lab_helpers.py", "src/notebooks/data_quality_report.py"])
def test_every_magic_cell_starts_with_its_magic_command(notebook):
    cells = (ROOT / notebook).read_text().split("# COMMAND ----------")
    for cell in cells:
        lines = [line for line in cell.strip().splitlines() if line]
        if lines and lines[0].startswith("# MAGIC"):
            assert re.match(r"# MAGIC %\w+", lines[0]), lines[0]
