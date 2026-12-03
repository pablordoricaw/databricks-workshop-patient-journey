"""Workshop lab: per-participant names, specs, copy and cleanup (offline)."""

import os
import re
import sys
from datetime import datetime

import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "lab"))
import lab_helpers as lh  # noqa: E402
import lab_notebook as nb  # noqa: E402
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
                    jid = uc.add_job(me, body["name"], body.get("tags"))
                    uc.jobs[jid]["settings"] = body
                    return {"job_id": jid}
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
                if path == "/api/2.0/workspace/get-status" and query["path"].endswith(".md"):
                    if query["path"] not in uc.folders:
                        raise ApiError("RESOURCE_DOES_NOT_EXIST", f"Path ({query['path']}) doesn't exist.")
                    return {"object_id": 99}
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
    assert n["landing"] == "/Volumes/workshop/jane_doe_acme_com_patient_journey_raw/landing"
    assert n["event_log_table"].startswith("workshop.jane_doe_acme_com_patient_journey_logs.")


def test_the_markdown_report_is_written_to_out_reports_in_the_lab_folder():
    n = lh.names_for("jane_doe_acme_com", "jane.doe@acme.com", "workshop", LAB_FOLDER.format(me="jane.doe@acme.com"))
    assert n["reports_folder"] == f"{n['lab_folder']}/out/reports"
    assert n["report_markdown"] == f"{n['lab_folder']}/out/reports/DATA_QUALITY_REPORT.md"


def test_the_markdown_report_link_names_the_file_once_the_job_has_written_it():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    assert lab.report_markdown_link() is None
    uc.folders.add(lab.n["report_markdown"])
    assert lab.report_markdown_link() == f"https://ws.example/#workspace{lab.n['report_markdown']}"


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


def lab_with_data(tmp_path, files_per_folder, mtime=None):
    """A started lab whose lab folder has the given number of sample files in each data folder.

    mtime maps a data folder to the modification time its files get (seconds), to stand for an older or newer copy."""
    lab_folder = tmp_path / "databricks-workshop-patient-journey"
    for sub, count in files_per_folder.items():
        (lab_folder / "data" / sub).mkdir(parents=True)
        for i in range(count):
            source = lab_folder / "data" / sub / f"{sub}-{i:05d}.csv.gz"
            source.write_bytes(b"x" * (i + 1))
            if mtime and sub in mtime:
                os.utime(source, (mtime[sub], mtime[sub]))
    lab = lab_for(FakeUC(), "a@lab.example", lab_folder=str(lab_folder))
    lab.start()
    return lab


def test_land_data_reads_the_lab_folder_and_holds_back_the_change_batch(tmp_path):
    lab = lab_with_data(tmp_path, {"patients": 8, "conditions": 8, "patients_delta": 1})
    landing = tmp_path / "landing"
    assert lab.land_data(landing=str(landing)) == {"landed": 16, "skipped": 0}
    assert sorted(p.name for p in landing.iterdir()) == ["conditions", "patients"]
    assert lab.land_data(landing=str(landing)) == {"landed": 0, "skipped": 16}
    assert lab.load_change_batch(landing=str(landing))["landed"] == 1
    assert sorted(p.name for p in (landing / "patients").iterdir())[-1] == "patients_delta-00000.csv.gz"
    assert not (landing / "patients_delta").exists()


def test_the_change_batch_lands_later_than_the_base_files_even_when_its_source_file_is_older(tmp_path):
    # The patient history is ordered by each file's modification time in the landing volume, so a copy must give the
    # file the time it landed, not the time it has in the lab folder. The base sources are dated in the future, so
    # a copy that kept the source times would put them after the change batch.
    future, past = 4_000_000_000, 1_000_000_000
    lab = lab_with_data(tmp_path, {"patients": 1, "conditions": 1, "patients_delta": 1},
                               mtime={"patients": future, "conditions": future, "patients_delta": past})
    landing = tmp_path / "landing"
    lab.land_data(landing=str(landing))
    lab.load_change_batch(landing=str(landing))
    base, delta = (os.stat(landing / "patients" / name).st_mtime_ns
                   for name in ("patients-00000.csv.gz", "patients_delta-00000.csv.gz"))
    assert base < future * 10**9 and delta > base


def test_the_pipeline_definition_check_asks_for_every_value_the_pipeline_code_reads():
    assert ROOT / lh.PIPELINE_CODE == pc.PIPELINE_DIR
    files = pc.pipeline_files()
    assert files, "no pipeline files in the lab files"
    assert set().union(*(pc.conf_keys(pc.parse(p)) for p in files)) == set(lh.PIPELINE_CONFIGURATION)
    n = lh.names_for("a_lab_example", "a@lab.example", "workshop", LAB_FOLDER.format(me="a@lab.example"))
    assert all(n[name].startswith(n["prefix"]) or n["prefix"] in n[name] for name, _ in lh.PIPELINE_CONFIGURATION.values())


WRITES = {("POST", "/api/2.0/pipelines"), ("POST", "/api/2.2/jobs/create"), ("POST", "/api/2.2/jobs/reset")}


def writes(uc):
    return [(m, p) for _, m, p in uc.calls if (m, p) in WRITES or (m == "PUT" and p.startswith("/api/2.0/pipelines/"))]


def test_the_skeletons_pipeline_definition_is_rejected_with_what_to_fix_and_creates_nothing():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    with pytest.raises(lh.LabError) as err:
        nb.run_cell(nb.NOTEBOOK, "lab.create_pipeline(", nb.namespace(lab))
    message = str(err.value)
    assert message.startswith("Your pipeline definition isn't ready yet. Fix this, then run the cell again:\n")
    assert "- libraries is empty: point the pipeline at your transformations folder" in message
    assert "- configuration has no landing_path" in message and "- configuration has no gold_schema" in message
    assert writes(uc) == [] and uc.pipelines == {}


def test_the_skeletons_job_definition_is_rejected_with_what_to_fix_and_creates_nothing():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    pid = uc.add_pipeline("a@lab.example", lab.n["pipeline"], lh.lab_tags(lab.n["prefix"]))
    with pytest.raises(lh.LabError) as err:
        nb.run_cell(nb.NOTEBOOK, "lab.create_job(", {**nb.namespace(lab), "pipeline_id": pid})
    message = str(err.value)
    assert message.startswith("Your job definition isn't ready yet.")
    assert "- no task runs your pipeline" in message and "- data_quality_report's run_if is None" in message
    assert writes(uc) == [] and uc.jobs == {}


def test_a_job_needs_your_pipeline_first():
    uc = FakeUC()
    lab = lab_for(uc, "a@lab.example")
    lab.start()
    with pytest.raises(lh.LabError, match=r"No pipeline yet: run the cell under Step 5 first"):
        lab.create_job({"name": lab.n["job"]})
    assert writes(uc) == []


def test_the_report_gets_only_parameters_its_notebook_declares():
    lab = lab_for(FakeUC(), "a@lab.example")
    lab.start()
    params = lab.report_parameters()
    widgets = set(re.findall(r'dbutils\.widgets\.text\("(\w+)"', (ROOT / "lab/data_quality_report/data_quality_report.py").read_text()))
    assert set(params) <= widgets and "report_markdown_path" in params
    assert params["report_markdown_path"] == lab.n["report_markdown"]
    assert params["event_log_table"] == lab.n["event_log_table"]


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
    uc.add_pipeline(me, lab.n["pipeline"], lh.lab_tags(lab.n["prefix"]))
    uc.add_job(me, lab.n["job"], lh.lab_tags(lab.n["prefix"]))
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


@pytest.mark.parametrize("notebook", ["lab/patient_journey_lab.py", "lab/lab_helpers.py", "lab/data_quality_report/data_quality_report.py"])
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


# lab.check(): each layer's row counts against the expected counts, then the exercises the counts can't see (silver's
# expectations and the patient history's start times), stopping at the first layer that is off.

BEFORE = lh.EXPECTED_COUNTS["before_change_batch"]
AFTER = lh.EXPECTED_COUNTS["after_change_batch"]
BASE_FILES_TIME = datetime(2026, 12, 1, 22, 58, 13)
CHANGE_BATCH_TIME = datetime(2026, 12, 1, 23, 20, 4)


def solved(loaded=False):
    """What lab.check() finds on a solved pipeline: the inputs of check_layers, before or after the change batch."""
    file_times = {BASE_FILES_TIME, CHANGE_BATCH_TIME} if loaded else {BASE_FILES_TIME}
    return {
        "counts": dict(AFTER if loaded else BEFORE),
        "expectations": {table: set(names) for table, names in lh.EXPECTED_EXPECTATIONS.items()},
        "start_times": set(file_times),
        "file_times": file_times,
    }


def check(loaded=False, **changed):
    """check_layers on a solved pipeline with some of its inputs changed."""
    return lh.check_layers(change_batch_loaded=loaded, **{**solved(loaded), **changed})


def test_check_reports_every_layer_ok_on_a_solved_pipeline():
    for loaded in (False, True):
        lines = check(loaded)
        assert [line.split(":")[0] for line in lines] == ["bronze", "silver", "gold"]
        assert all(line.endswith(": OK") for line in lines), lines


def test_check_names_the_first_table_that_is_off_with_its_counts_and_a_hint():
    lines = check(counts={**BEFORE, "patients_silver": 23_461})
    assert lines[0] == "bronze: OK"
    assert lines[1].startswith("silver: patients_silver has 23,461 rows, expected 23,453: is valid_gender dropping")
    assert lines[2] == "gold: not checked until silver is right"


def test_check_gives_a_different_hint_for_too_few_rows():
    too_many = check(counts={**BEFORE, "patients_silver": 23_461})[1]
    too_few = check(counts={**BEFORE, "patients_silver": 23_000})[1]
    assert too_many != too_few and "only warn" in too_few


def test_check_stops_at_the_first_layer_even_when_later_ones_are_off_too():
    # An empty patient history (the AUTO CDC flow still a stub) also empties gold: silver is the one to fix.
    lines = check(counts={**BEFORE, "patients_scd2": 0, "patients_conditions": 0, "active_conditions_summary": 0},
                  start_times=set())
    assert lines[1].startswith("silver: patients_scd2 has 0 rows, expected 23,453: is the AUTO CDC flow")
    assert lines[2] == "gold: not checked until silver is right"


def test_check_reminds_you_a_fixed_streaming_table_needs_a_full_refresh_but_not_for_a_materialized_view():
    silver = check(counts={**BEFORE, "patients_silver": 23_461})[1]
    gold = check(counts={**BEFORE, "active_conditions_summary": 1_221_626})[2]
    assert "lab.run_job(full_refresh=True)" in silver
    assert "full" not in gold and gold.startswith("gold: active_conditions_summary has 1,221,626 rows, expected 26,471")


def test_check_after_the_change_batch_still_tells_you_to_run_a_full_refresh():
    # The patient history is sequenced by when each file arrived, so a full refresh after the change batch keeps it.
    after = check(True, counts={**AFTER, "patients_silver": AFTER["patients_silver"] + 8})[1]
    before = check(counts={**BEFORE, "patients_silver": BEFORE["patients_silver"] + 8})[1]
    assert "lab.run_job(full_refresh=True)" in after and "facilitator" not in after
    assert after.split(": is ")[1] == before.split(": is ")[1]  # the same hint and refresh note


def test_check_says_which_table_does_not_exist_yet():
    lines = check(counts={**BEFORE, "patients_bronze": None})
    assert lines[0].startswith("bronze: patients_bronze doesn't exist yet: run the job")
    assert lines[1:] == ["silver: not checked until bronze is right", "gold: not checked until bronze is right"]


def test_check_says_silver_is_missing_the_warning_the_counts_cant_see():
    expectations = solved()["expectations"]
    lines = check(expectations={**expectations, "patients_silver": expectations["patients_silver"] - {"valid_lifespan"}})
    assert lines[0] == "bronze: OK"
    assert lines[1].startswith("silver: patients_silver doesn't have the expectation valid_lifespan: ")
    assert "death date before the birth date" in lines[1] and "(expect)" in lines[1]
    assert "full_refresh" not in lines[1]  # an expectation shows on the next run of any kind
    assert lines[2] == "gold: not checked until silver is right"


def test_check_names_a_missing_given_expectation_with_a_general_hint():
    expectations = solved()["expectations"]
    lines = check(expectations={**expectations, "conditions_silver": set()})
    assert lines[1].startswith("silver: conditions_silver doesn't have the expectations valid_condition_description, "
                               "valid_patient_id, valid_start_date: are they still declared")


def test_check_says_the_history_doesnt_start_when_the_patient_files_arrived():
    # The file_time stub (ingestion_time) gives a history that looks right: only its start times show it.
    for loaded in (False, True):
        ingested = datetime(2026, 12, 2, 9, 41, 7)
        lines = check(loaded, start_times={ingested} | ({CHANGE_BATCH_TIME} if loaded else set()))
        assert lines[1].startswith("silver: patients_scd2 has versions that start at a time no patient file arrived "
                                   "(2026-12-02 09:41:07): ")
        assert "_metadata.file_modification_time" in lines[1] and "lab.run_job(full_refresh=True)" in lines[1]
        assert lines[2] == "gold: not checked until silver is right"


def test_check_blames_file_time_when_the_history_loses_versions_after_the_change_batch():
    # Seen in the sandbox: after the change batch, a full refresh with the file_time stub reads every file at once, so the
    # base and changed records share an ingestion_time and AUTO CDC keeps one version of each changed patient.
    ingested = datetime(2026, 12, 3, 0, 1, 2)
    lines = check(True, counts={**AFTER, "patients_scd2": BEFORE["patients_scd2"]}, start_times={ingested})
    assert lines[1].startswith("silver: patients_scd2 has versions that start at a time no patient file arrived")


def test_check_still_points_an_empty_history_at_the_auto_cdc_flow():
    lines = check(counts={**BEFORE, "patients_scd2": 0}, start_times=set())
    assert lines[1].startswith("silver: patients_scd2 has 0 rows, expected 23,453: is the AUTO CDC flow")


def test_check_counts_silver_rows_before_its_expectations_and_history():
    lines = check(counts={**BEFORE, "conditions_silver": 0}, expectations={}, start_times={datetime(2000, 1, 1)})
    assert lines[1].startswith("silver: conditions_silver has 0 rows")


def declared_expectations(folder):
    """{table: expectation names} of every table that declares any, in the pipeline files of a folder."""
    return {table: set(dataset["expectations"]) for path in pc.pipeline_files(folder)
            for table, dataset in pc.datasets(pc.parse(path)).items() if dataset["expectations"]}


def test_check_sees_the_skeletons_missing_warning():
    lines = check(expectations=declared_expectations(pc.PIPELINE_DIR))
    assert lines[1].startswith("silver: patients_silver doesn't have the expectation valid_lifespan")


class FakeSpark:
    """Just enough of Spark for lab.check(): spark.table(name) and the declared expectations query. A missing table
    raises like Spark does."""

    def __init__(self, tables, expectation_rows):
        self.tables, self.expectation_rows, self.sql_args = tables, expectation_rows, None

    def table(self, name):
        if name not in self.tables:
            raise Exception(f"[TABLE_OR_VIEW_NOT_FOUND] The table or view `{name}` cannot be found.")
        return self.tables[name]

    def sql(self, query, args=None):
        assert query == lh.DECLARED_EXPECTATIONS_SQL
        self.sql_args = args
        if args["event_log"] not in self.tables:
            raise Exception(f"[TABLE_OR_VIEW_NOT_FOUND] The table or view `{args['event_log']}` cannot be found.")
        return FakeFrame(self.expectation_rows)


class FakeFrame:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class FakeTable:
    """A table's row count, and the values of some of its columns."""

    def __init__(self, n, values=None):
        self.n, self.values = n, values or {}

    def count(self):
        return self.n

    def select(self, column):
        return FakeDistinct([(v,) for v in self.values[column]])


class FakeDistinct(FakeFrame):
    def distinct(self):
        return FakeFrame(list(dict.fromkeys(self.rows)))


def checked_lab(tmp_path, change_batch_copied, state=None, event_log=True):
    """A started lab whose tables hold what `state` (check_layers' inputs, solved() by default) says."""
    state = state or solved(change_batch_copied)
    lab_folder = tmp_path / "lab_folder"
    (lab_folder / "data" / "patients_delta").mkdir(parents=True)
    (lab_folder / "data" / "patients_delta" / "patients_delta-00000.csv.gz").write_bytes(b"x")
    landing = tmp_path / "landing"
    (landing / "patients").mkdir(parents=True)
    if change_batch_copied:
        (landing / "patients" / "patients_delta-00000.csv.gz").write_bytes(b"x")
    lab = lab_for(FakeUC(), "a@lab.example", lab_folder=str(lab_folder))
    lab.start()
    file_times = sorted(state["file_times"])
    values = {"patients_bronze": {"_metadata.file_modification_time": file_times * 3},
              "patients_scd2": {"__START_AT": sorted(state["start_times"]) * 2}}
    tables = {lab.t(layer, table): FakeTable(state["counts"][table], values.get(table))
              for layer, table in lh.CHECKED_TABLES if state["counts"].get(table) is not None}
    if event_log:
        tables[lab.n["event_log_table"]] = FakeTable(0)
    rows = [(table, name) for table, names in state["expectations"].items() for name in sorted(names)]
    lab.spark = FakeSpark(tables, rows)
    logs = []
    lab.log = logs.append
    return lab, str(landing), logs


@pytest.mark.parametrize("copied", [False, True], ids=["before", "after"])
def test_lab_check_reads_your_tables_and_event_log_and_knows_whether_the_change_batch_is_loaded(tmp_path, copied):
    lab, landing, logs = checked_lab(tmp_path, change_batch_copied=copied)
    assert lab.check(landing=landing) == ["bronze: OK", "silver: OK", "gold: OK"] == logs
    assert lab.spark.sql_args == {"event_log": lab.n["event_log_table"]}


def test_lab_check_after_loading_the_change_batch_but_before_the_job_reran(tmp_path):
    lab, landing, _ = checked_lab(tmp_path, change_batch_copied=True, state=solved(False))
    assert lab.check(landing=landing)[0].startswith("bronze: patients_bronze has 23,461 rows, expected 23,465")


def test_lab_check_reports_a_missing_table_instead_of_failing(tmp_path):
    state = solved()
    state["counts"]["patients_bronze"] = None
    lab, landing, _ = checked_lab(tmp_path, change_batch_copied=False, state=state, event_log=False)
    assert "doesn't exist yet" in lab.check(landing=landing)[0]


def test_lab_check_reads_the_expectations_from_the_event_log(tmp_path):
    state = solved()
    state["expectations"]["patients_silver"].discard("valid_lifespan")
    lab, landing, _ = checked_lab(tmp_path, change_batch_copied=False, state=state)
    assert lab.check(landing=landing)[1].startswith("silver: patients_silver doesn't have the expectation valid_lifespan")


def test_lab_check_compares_the_history_start_times_with_the_patient_file_times(tmp_path):
    state = solved()
    state["start_times"] = {datetime(2026, 12, 2, 9, 41, 7)}
    lab, landing, _ = checked_lab(tmp_path, change_batch_copied=False, state=state)
    assert lab.check(landing=landing)[1].startswith("silver: patients_scd2 has versions that start at a time no patient")


def test_run_job_can_ask_for_a_full_refresh_of_the_pipeline():
    lab = lab_for(FakeUC(), "a@lab.example")
    lab.start()
    lab.log = lambda _line: None
    bodies = []
    fake_finished_run(lab, "SUCCESS", [])
    fake = lab.w.api_client.do

    def do(method, path, body=None, query=None):
        if path == "/api/2.2/jobs/run-now":
            bodies.append(body)
        return fake(method, path, body=body, query=query)

    lab.w.api_client.do = do
    lab.run_job(poll_seconds=1, sleep=lambda _s: None)
    lab.run_job(full_refresh=True, poll_seconds=1, sleep=lambda _s: None)
    assert bodies == [{"job_id": 7}, {"job_id": 7, "pipeline_params": {"full_refresh": True}}]
