"""Workshop lab: per-participant names, specs, copy and cleanup (offline)."""

import re
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "lab"))
import lab_helpers as lh  # noqa: E402
import pipeline_code as pc  # noqa: E402


class ApiError(Exception):
    def __init__(self, code, msg=""):
        super().__init__(msg or code)
        self.error_code = code


class FakeUC:
    """Just enough of the workspace REST API for the lab."""

    def __init__(self):
        self.schemas = {}  # name -> {"owner", "comment"}
        self.catalogs = set()
        self.calls = []
        self.pipelines = {}  # id -> {"creator", "spec"}
        self.jobs = {}  # id -> {"creator", "settings"}
        self.folders = set()  # workspace folder paths
        self.page_size = 2  # small, so listing has to follow next_page_token

    def add_pipeline(self, creator, name, tags):
        pid = f"p{len(self.pipelines) + 1}"
        self.pipelines[pid] = {"creator": creator, "spec": {"name": name, "tags": tags}}
        return pid

    def add_job(self, creator, name, tags):
        jid = len(self.jobs) + 1
        self.jobs[jid] = {"creator": creator, "settings": {"name": name, "tags": tags}}
        return jid

    def _page(self, items, query):
        start = int((query or {}).get("page_token") or 0)
        page = {"items": items[start:start + self.page_size]}
        if start + self.page_size < len(items):
            page["next_page_token"] = str(start + self.page_size)
        return page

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
                if path == "/api/2.0/pipelines" and method == "POST":
                    pid = uc.add_pipeline(me, body["name"], body.get("tags"))
                    uc.pipelines[pid]["spec"] = body
                    return {"pipeline_id": pid}
                if path == "/api/2.0/pipelines" and method == "GET":
                    # like the real list: no tags, so callers have to get each pipeline to see them
                    page = uc._page([{"pipeline_id": k, "name": v["spec"]["name"], "creator_user_name": v["creator"]}
                                     for k, v in uc.pipelines.items()], query)
                    return {"statuses": page.pop("items"), **page}
                if path.startswith("/api/2.0/pipelines/"):
                    pid = path.rsplit("/", 1)[1]
                    if pid not in uc.pipelines:
                        raise ApiError("RESOURCE_DOES_NOT_EXIST", f"Pipeline {pid} does not exist")
                    if method == "GET":
                        p = uc.pipelines[pid]
                        return {"pipeline_id": pid, "name": p["spec"]["name"], "creator_user_name": p["creator"], "spec": p["spec"]}
                    if method == "PUT":
                        uc.pipelines[pid]["spec"] = body
                        return {}
                    if method == "DELETE":
                        del uc.pipelines[pid]
                        return {}
                if path == "/api/2.2/jobs/create":
                    return {"job_id": uc.add_job(me, body["name"], body.get("tags"))}
                if path == "/api/2.2/jobs/reset":
                    uc.jobs[body["job_id"]]["settings"] = body["new_settings"]
                    return {}
                if path == "/api/2.2/jobs/list":
                    jobs = [{"job_id": k, "creator_user_name": v["creator"], "settings": v["settings"]} for k, v in uc.jobs.items()
                            if not (query or {}).get("name") or v["settings"]["name"] == query["name"]]
                    page = uc._page(jobs, query)
                    return {"jobs": page.pop("items"), "has_more": "next_page_token" in page, **page}
                if path == "/api/2.2/jobs/delete":
                    if body["job_id"] not in uc.jobs:
                        raise ApiError("RESOURCE_DOES_NOT_EXIST", f"Job {body['job_id']} does not exist")
                    del uc.jobs[body["job_id"]]
                    return {}
                if path == "/api/2.0/workspace/delete":
                    gone = {f for f in uc.folders if f == body["path"] or f.startswith(body["path"] + "/")}
                    if not gone:
                        raise ApiError("RESOURCE_DOES_NOT_EXIST", f"Path ({body['path']}) doesn't exist.")
                    uc.folders -= gone
                    return {}
                if path.startswith("/api/2.1/unity-catalog/schemas/") and method == "GET":
                    name = path.rsplit(".", 1)[1]
                    if name not in uc.schemas:
                        raise ApiError("SCHEMA_DOES_NOT_EXIST", "does not exist")
                    return {"name": name, **uc.schemas[name]}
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


def test_pipeline_spec_matches_the_pipeline_code_and_is_namespaced():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    n = lab.start()
    spec = lab.pipeline_spec()
    assert ROOT / lh.PIPELINE_CODE == pc.PIPELINE_DIR
    files = pc.pipeline_files()
    assert files, "no pipeline solution files"
    used = set().union(*(pc.conf_keys(pc.parse(p)) for p in files))
    assert used == set(spec["configuration"])
    assert spec["name"] == n["pipeline"] and spec["serverless"] is True
    assert spec["root_path"] == f"{n['lab_folder']}/src/pipeline"
    # Until the skeleton is generated (#5), the lab runs the solution files themselves.
    assert spec["libraries"] == [{"glob": {"include": f"{n['lab_folder']}/{lh.PIPELINE_CODE}/**"}}]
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


def fake_finished_run(lab, result_state, tasks, life_cycle_state="TERMINATED"):
    """Fake the API so the job's next run ends at once: tasks are (task_key, result_state or None)."""

    def do(method, path, body=None, query=None):
        if path == "/api/2.2/jobs/list":
            return {"jobs": [{"job_id": 7, "creator_user_name": "a@lab.example"}]}
        if path == "/api/2.2/jobs/run-now":
            return {"run_id": 42}
        if path == "/api/2.2/jobs/runs/get":
            return {
                "state": {"life_cycle_state": life_cycle_state, "result_state": result_state},
                "tasks": [
                    {"task_key": k, "state": {"life_cycle_state": life_cycle_state, **({"result_state": r} if r else {})}}
                    for k, r in tasks
                ],
            }
        return {}

    lab.w.api_client.do = do


def test_run_job_stops_with_the_run_link_when_the_pipeline_fails_but_the_report_runs():
    # The report task runs even after a pipeline failure (run_if ALL_DONE), so Jobs calls the run
    # SUCCESS_WITH_FAILURES: only the leaf task's result decides the run's result.
    lab = lab_for(FakeUC(), "a@lab.example")
    lab.start()
    lab.log = lambda _line: None
    fake_finished_run(lab, "SUCCESS_WITH_FAILURES", [("patient_journey_tracking_pipeline", "FAILED"), ("data_quality_report", "SUCCESS")])
    with pytest.raises(lh.LabError) as err:
        lab.run_job(poll_seconds=1, sleep=lambda _s: None)
    message = str(err.value)
    assert "https://ws.example/jobs/7/runs/42" in message
    assert "patient_journey_tracking_pipeline" in message and "data_quality_report" not in message


@pytest.mark.parametrize("result, report", [("FAILED", "FAILED"), ("CANCELED", "UPSTREAM_CANCELED"), ("TIMEDOUT", "UPSTREAM_CANCELED")])
def test_run_job_stops_with_the_run_link_when_the_run_fails_or_is_cancelled(result, report):
    lab = lab_for(FakeUC(), "a@lab.example")
    lab.start()
    lab.log = lambda _line: None
    fake_finished_run(lab, result, [("patient_journey_tracking_pipeline", result), ("data_quality_report", report)])
    with pytest.raises(lh.LabError, match=result) as err:
        lab.run_job(poll_seconds=1, sleep=lambda _s: None)
    assert "https://ws.example/jobs/7/runs/42" in str(err.value)


def test_run_job_names_tasks_that_never_started_by_their_state_when_the_run_errors():
    lab = lab_for(FakeUC(), "a@lab.example")
    lab.start()
    lab.log = lambda _line: None
    fake_finished_run(lab, None, [("patient_journey_tracking_pipeline", None)], life_cycle_state="INTERNAL_ERROR")
    with pytest.raises(lh.LabError) as err:
        lab.run_job(poll_seconds=1, sleep=lambda _s: None)
    message = str(err.value)
    assert "patient_journey_tracking_pipeline INTERNAL_ERROR" in message and "None" not in message
    assert "https://ws.example/jobs/7/runs/42" in message


def set_up_lab(uc, me):
    lab = lab_for(uc, me)
    lab.start()
    lab.create_storage()
    lab.create_pipeline_and_job()
    uc.folders |= {lab.lab_folder, f"{lab.lab_folder}/lab", lab.n["reports_folder"]}
    return lab


def test_cleanup_deletes_your_lab_objects_and_leaves_everyone_elses():
    uc = FakeUC()
    a, b = set_up_lab(uc, "a@lab.example"), set_up_lab(uc, "b@lab.example")
    a_tags = {"lab": lh.LAB_MARKER, "user_prefix": a.n["prefix"]}
    uc.add_pipeline("a@lab.example", "renamed in the UI", a_tags)  # still a's, whatever its name
    uc.add_job("a@lab.example", "renamed in the UI", a_tags)
    uc.add_pipeline("a@lab.example", "a's own pipeline, not from the lab", {})
    uc.add_pipeline("b@lab.example", a.n["pipeline"], a_tags)  # b copied a's name and tags
    uc.add_job("b@lab.example", a.n["job"], a_tags)

    a.cleanup(confirm=True)

    assert sorted(uc.schemas) == sorted(b.n[layer] for layer in lh.LAYERS)
    assert sorted((p["creator"], p["spec"]["name"]) for p in uc.pipelines.values()) == [
        ("a@lab.example", "a's own pipeline, not from the lab"),
        ("b@lab.example", a.n["pipeline"]),
        ("b@lab.example", b.n["pipeline"]),
    ]
    assert sorted((j["creator"], j["settings"]["name"]) for j in uc.jobs.values()) == [
        ("b@lab.example", a.n["job"]),
        ("b@lab.example", b.n["job"]),
    ]
    assert uc.folders == {a.lab_folder, f"{a.lab_folder}/lab", b.lab_folder, f"{b.lab_folder}/lab", b.n["reports_folder"]}


def test_cleanup_leaves_schemas_with_your_names_that_someone_else_owns():
    # jane.doe@ and jane_doe@ share a user prefix; the one who created the schemas owns them
    uc = FakeUC()
    owner = set_up_lab(uc, "jane.doe@lab.example")
    other = lab_for(uc, "jane_doe@lab.example")
    other.start()
    assert other.n["prefix"] == owner.n["prefix"]
    other.cleanup(confirm=True)
    assert sorted(uc.schemas) == sorted(owner.n[layer] for layer in lh.LAYERS)


def test_cleanup_deletes_nothing_until_you_confirm():
    uc = FakeUC()
    a = set_up_lab(uc, "a@lab.example")
    before = (dict(uc.schemas), dict(uc.pipelines), dict(uc.jobs), set(uc.folders))
    assert a.cleanup() == [] and a.cleanup(confirm=False) == []
    assert (uc.schemas, uc.pipelines, uc.jobs, uc.folders) == before


def test_cleanup_twice_is_safe():
    uc = FakeUC()
    a = set_up_lab(uc, "a@lab.example")
    assert sorted(d.split()[0] for d in a.cleanup(confirm=True)) == ["folder", "job", "pipeline"] + ["schema"] * 5
    assert a.cleanup(confirm=True) == []
    assert not uc.schemas and not uc.pipelines and not uc.jobs and uc.folders == {a.lab_folder, f"{a.lab_folder}/lab"}


def test_participant_notebook_calls_only_existing_helpers_and_is_rendered_fully():
    src = (ROOT / "lab/patient_journey_lab.py").read_text()
    assert src.startswith("# Databricks notebook source")
    run_cells = [c for c in src.split("# COMMAND ----------") if "%run" in c]
    assert len(run_cells) == 1 and run_cells[0].strip() == "# MAGIC %run ./lab_helpers"
    for method in set(re.findall(r"\blab\.(\w+)\(", src)) | set(re.findall(r"\bLab\.(\w+)\(", src)):
        assert hasattr(lh.Lab, method), method
    for helper in ("default_catalog", "lab_folder_from"):
        assert f"{helper}(" in src, helper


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


JANE = "jane.doe@acme.com"
JANE_TAGS = {"lab": lh.LAB_MARKER, "user_prefix": "jane_doe_acme_com"}


@pytest.mark.parametrize("tags, creator, mine", [
    (JANE_TAGS, JANE, True),
    ({**JANE_TAGS, "team": "x"}, JANE, True),
    (JANE_TAGS, "bob@acme.com", False),  # someone else made it, even if they copied Jane's tags
    ({**JANE_TAGS, "user_prefix": "bob_acme_com"}, JANE, False),
    ({"user_prefix": "jane_doe_acme_com"}, JANE, False),  # not a lab object
    ({}, JANE, False),
    (None, JANE, False),
])
def test_a_lab_object_is_yours_only_with_the_lab_tag_your_prefix_and_you_as_creator(tags, creator, mine):
    assert lh.is_lab_object_of(tags, creator, JANE) is mine
