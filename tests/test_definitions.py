"""The pipeline and job definitions in the lab notebook's solution, and the helpers' checks of them (offline).

This reads solutions/, so it is maintainer-only (MAINTAINER_ONLY in the Makefile). The correct definitions are the
solution's, so they don't ship on main either."""

import pytest

import lab_helpers as lh
import lab_notebook as nb
from test_lab import FakeUC, lab_for

ME = "a@lab.example"


def solved_lab():
    """A started lab on a fake workspace, after the solution's definition cells ran: (uc, lab, the cells' names)."""
    uc = FakeUC()
    lab = lab_for(uc, ME)
    lab.start()
    ns = nb.namespace(lab)
    nb.run_cell(nb.SOLUTION, "lab.create_pipeline(", ns)
    nb.run_cell(nb.SOLUTION, "lab.create_job(", ns)
    return uc, lab, ns


def test_the_solution_creates_the_same_pipeline_and_job_as_the_helpers_did_before_issue_7():
    uc, lab, ns = solved_lab()
    n, folder = lab.n, lab.lab_folder
    (pid, pipeline), = uc.pipelines.items()
    assert ns["pipeline_id"] == pid
    assert pipeline["spec"] == {
        "name": n["pipeline"], "catalog": "workshop", "schema": n["bronze"],
        "serverless": True, "channel": "CURRENT", "continuous": False, "development": False,
        "root_path": f"{folder}/lab/pipeline",
        "libraries": [{"glob": {"include": f"{folder}/lab/pipeline/transformations/**"}}],
        "configuration": {"landing_path": n["landing"], "bronze_schema": n["bronze"],
                          "silver_schema": n["silver"], "gold_schema": n["gold"]},
        "event_log": {"catalog": "workshop", "schema": n["logs"], "name": "event_log_patient_journey"},
        "tags": {"lab": "patient-journey-lab", "user_prefix": n["prefix"]},
    }
    (job,) = uc.jobs.values()
    assert job["settings"] == {
        "name": n["job"], "max_concurrent_runs": 1, "queue": {"enabled": True},
        "performance_target": "PERFORMANCE_OPTIMIZED",
        "tags": {"lab": "patient-journey-lab", "user_prefix": n["prefix"]},
        "tasks": [
            {"task_key": "patient_journey_tracking_pipeline", "pipeline_task": {"pipeline_id": pid}},
            {
                "task_key": "data_quality_report",
                "depends_on": [{"task_key": "patient_journey_tracking_pipeline"}],
                "run_if": "ALL_DONE",
                "notebook_task": {
                    "notebook_path": f"{folder}/lab/data_quality_report/data_quality_report",
                    "source": "WORKSPACE",
                    "base_parameters": {
                        "catalog": "workshop",
                        "event_log_table": f"workshop.{n['logs']}.event_log_patient_journey",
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


# The checks of a pipeline definition: the solution's, with one thing changed.


def solution_pipeline():
    _, lab, ns = solved_lab()
    return lab, ns["pipeline"]


def test_the_solution_pipeline_has_no_problems():
    lab, pipeline = solution_pipeline()
    assert lh.pipeline_problems(pipeline, lab.n) == []


@pytest.mark.parametrize("change, problem", [
    ({"libraries": []}, "libraries is empty: point the pipeline at your transformations folder"),
    ({"libraries": [{"glob": {"include": "/Workspace/Users/a@lab.example/elsewhere/**"}}]},
     "libraries doesn't include every file in your transformations folder"),
    ({"configuration": {}}, "configuration has no landing_path: set it to your landing volume (lab.n[\"landing\"])"),
    ({"name": "my_pipeline"}, "name is my_pipeline"),
    ({"tags": {}}, "tags don't have your lab tags"),
    ({"event_log": None}, "event_log is not your event log"),
    ({"serverless": False}, "serverless is False"),
    ({"continuous": True}, "continuous is True"),
], ids=["no-libraries", "other-folder", "no-configuration", "name", "tags", "event-log", "serverless", "continuous"])
def test_a_pipeline_definition_with_something_wrong_gets_a_problem_that_says_what_to_fix(change, problem):
    lab, pipeline = solution_pipeline()
    problems = lh.pipeline_problems({**pipeline, **change}, lab.n)
    assert any(p.startswith(problem) for p in problems), problems


def test_each_configuration_value_the_code_reads_is_checked():
    lab, pipeline = solution_pipeline()
    wrong = {**pipeline["configuration"], "silver_schema": lab.n["gold"]}
    del wrong["gold_schema"]
    assert lh.pipeline_problems({**pipeline, "configuration": wrong}, lab.n) == [
        f"configuration's silver_schema is {lab.n['gold']}: set it to your silver schema (lab.n[\"silver\"])",
        "configuration has no gold_schema: set it to your gold schema (lab.n[\"gold\"])",
    ]


def test_a_pipeline_definition_may_add_settings_the_lab_doesnt_rely_on():
    lab, pipeline = solution_pipeline()
    assert lh.pipeline_problems({**pipeline, "photon": True, "configuration": {**pipeline["configuration"], "x": "y"}},
                                lab.n) == []


# The checks of a job definition: the solution's, with one thing changed.


def solution_job():
    uc, lab, ns = solved_lab()
    return lab, ns["job"], ns["pipeline_id"]


def tasks_changed(job, pipeline_task=None, report=None, drop=()):
    """The job with its pipeline task and report task changed: each a dict of fields to set (None removes a field)."""
    pipeline, report_task = (dict(t) for t in job["tasks"])
    for task, change in ((pipeline, pipeline_task), (report_task, report)):
        for k, v in (change or {}).items():
            task.pop(k) if v is None else task.__setitem__(k, v)
    return {**job, "tasks": [t for t, name in ((pipeline, "pipeline"), (report_task, "report")) if name not in drop]}


def test_the_solution_job_has_no_problems():
    lab, job, pipeline_id = solution_job()
    assert lh.job_problems(job, lab.n, pipeline_id) == []


@pytest.mark.parametrize("change, problem", [
    (dict(drop=["pipeline"], report={"depends_on": None, "run_if": None}), "no task runs your pipeline"),
    (dict(pipeline_task={"pipeline_task": {"pipeline_id": "someone-elses"}}), "no task runs your pipeline"),
    (dict(drop=["report"]), "no task runs the data quality report"),
    (dict(report={"depends_on": None}), "data_quality_report doesn't run after patient_journey_tracking_pipeline"),
    (dict(report={"run_if": None}), "data_quality_report's run_if is None: set it so the report runs when"),
    (dict(report={"run_if": "ALL_SUCCESS"}), "data_quality_report's run_if is ALL_SUCCESS"),
    (dict(report={"notebook_task": {"notebook_path": "x", "base_parameters": {}}}), "no task runs the data quality report"),
], ids=["no-pipeline-task", "other-pipeline", "no-report", "no-depends-on", "no-run-if", "all-success", "other-notebook"])
def test_a_job_definition_with_a_task_wrong_gets_a_problem_that_says_what_to_fix(change, problem):
    lab, job, pipeline_id = solution_job()
    problems = lh.job_problems(tasks_changed(job, **change), lab.n, pipeline_id)
    assert any(p.startswith(problem) for p in problems), problems


def test_the_report_may_depend_on_a_pipeline_task_with_another_name():
    lab, job, pipeline_id = solution_job()
    renamed = tasks_changed(job, pipeline_task={"task_key": "pipeline"}, report={"depends_on": [{"task_key": "pipeline"}]})
    assert lh.job_problems(renamed, lab.n, pipeline_id) == []


@pytest.mark.parametrize("change, problem", [
    ({"name": "my_job"}, "name is my_job"),
    ({"tags": {"lab": "patient-journey-lab"}}, "tags don't have your lab tags"),
    ({"tasks": []}, "no task runs your pipeline"),
], ids=["name", "tags", "no-tasks"])
def test_a_job_definition_with_something_else_wrong_gets_a_problem(change, problem):
    lab, job, pipeline_id = solution_job()
    problems = lh.job_problems({**job, **change}, lab.n, pipeline_id)
    assert any(p.startswith(problem) for p in problems), problems


def test_the_reports_parameters_are_checked():
    lab, job, pipeline_id = solution_job()
    report = job["tasks"][1]["notebook_task"]
    changed = tasks_changed(job, report={"notebook_task": {**report, "base_parameters": {"catalog": "workshop"}}})
    assert lh.job_problems(changed, lab.n, pipeline_id) == [
        "data_quality_report's base_parameters aren't the report's: keep them as given (lab.report_parameters())"]


def test_running_the_definition_cells_again_updates_the_pipeline_and_job_it_created():
    uc, lab, ns = solved_lab()
    nb.run_cell(nb.SOLUTION, "lab.create_pipeline(", ns)
    nb.run_cell(nb.SOLUTION, "lab.create_job(", ns)
    assert len(uc.pipelines) == 1 and len(uc.jobs) == 1
    calls = [(m, p) for _, m, p in uc.calls]
    assert ("PUT", f"/api/2.0/pipelines/{ns['pipeline_id']}") in calls and ("POST", "/api/2.2/jobs/reset") in calls
    assert lh.job_problems(next(iter(uc.jobs.values()))["settings"], lab.n, ns["pipeline_id"]) == []


def test_a_definition_may_add_libraries_and_report_parameters():
    lab, pipeline = solution_pipeline()
    more = [*pipeline["libraries"], {"file": {"path": "/Workspace/Shared/extra.py"}}]
    assert lh.pipeline_problems({**pipeline, "libraries": more}, lab.n) == []
    _, job, pipeline_id = solution_job()
    report = job["tasks"][1]["notebook_task"]
    extra = tasks_changed(job, report={"notebook_task": {**report, "base_parameters": {**report["base_parameters"], "x": "1"}}})
    assert lh.job_problems(extra, lab.n, pipeline_id) == []
