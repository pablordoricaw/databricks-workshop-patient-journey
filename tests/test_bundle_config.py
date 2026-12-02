"""Bundle configuration: portable, self-consistent, no workspace-specific values (offline)."""

import re
from pathlib import Path

import yaml

from conftest import ROOT

RESOURCES = ROOT / "resources"


def load(name):
    return yaml.safe_load((RESOURCES / name).read_text())


def all_bundle_yaml():
    return [ROOT / "databricks.yml", *sorted(RESOURCES.glob("*.yml"))]


def test_no_workspace_specific_values_in_bundle_files():
    uuid = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b")
    for path in all_bundle_yaml():
        text = path.read_text()
        assert not uuid.search(text), f"hard-coded id in {path.name}"
        assert "host:" not in text, f"hard-coded workspace host in {path.name}"
        assert "@" not in text, f"hard-coded user in {path.name}"
        assert "/Workspace/Users/" not in text.replace("/Workspace/Users/${workspace.current_user.userName}", ""), path.name


def test_job_points_at_the_bundle_pipeline_and_an_existing_notebook():
    job = load("patient_journey.job.yml")["resources"]["jobs"]["patient_journey_job"]
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert tasks["patient_journey_tracking_pipeline"]["pipeline_task"]["pipeline_id"] == "${resources.pipelines.patient_journey.id}"
    report = tasks["data_quality_report"]
    assert report["run_if"] == "ALL_DONE"
    nb = (RESOURCES / report["notebook_task"]["notebook_path"]).resolve()
    assert nb.is_file() and nb.read_text().startswith("# Databricks notebook source")
    params = report["notebook_task"]["base_parameters"]
    assert set(params) == {"catalog", "event_log_table", "report_dir", "report_notebook_dir", "job_id", "run_id"}


def test_pipeline_sources_exist_and_every_sql_parameter_is_configured():
    pipe = load("patient_journey.pipeline.yml")["resources"]["pipelines"]["patient_journey"]
    assert pipe["serverless"] is True and "development" not in pipe
    include = pipe["libraries"][0]["glob"]["include"]
    folder = (RESOURCES / include.replace("/**", "")).resolve()
    sql_files = sorted(folder.glob("*.sql"))
    assert [p.name for p in sql_files] == [
        "01_bronze_load_tables.sql",
        "02_silver_load_tables.sql",
        "03_gold_load_tables.sql",
    ]
    used = set()
    for p in sql_files:
        used |= set(re.findall(r"\$\{([A-Za-z_][\w.]*)\}", p.read_text()))
    assert used == set(pipe["configuration"]), "SQL ${...} keys must match the pipeline configuration"
    assert (RESOURCES / pipe["root_path"]).resolve().is_dir()


def test_tables_are_never_written_to_a_hard_coded_schema_or_volume():
    for p in (ROOT / "src" / "pipeline" / "transformations").glob("*.sql"):
        text = p.read_text()
        assert "/Volumes/" not in text, p.name
        for target in re.findall(r"(?:TABLE|VIEW|INTO)\s+([\w${}.]+)", text):
            assert target.startswith("${"), f"{p.name}: {target} is not parameterised"


def test_event_log_name_matches_what_the_job_reads():
    pipe = load("patient_journey.pipeline.yml")["resources"]["pipelines"]["patient_journey"]
    job = load("patient_journey.job.yml")["resources"]["jobs"]["patient_journey_job"]
    report = [t for t in job["tasks"] if t["task_key"] == "data_quality_report"][0]
    ev = pipe["event_log"]
    assert report["notebook_task"]["base_parameters"]["event_log_table"] == f"{ev['catalog']}.{ev['schema']}.{ev['name']}"


def test_schemas_use_the_prefix_and_the_volume_lives_in_raw():
    storage = load("storage.yml")["resources"]
    assert set(storage["schemas"]) == {"raw", "bronze", "silver", "gold", "logs"}
    for key, s in storage["schemas"].items():
        assert s["name"] == "${var.schema_prefix}" + key
        assert s["catalog_name"] == "${var.catalog}"
    assert storage["volumes"]["landing"]["schema_name"] == "${resources.schemas.raw.name}"


def test_viewer_group_gets_read_only_access_on_every_target():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert bundle["variables"]["viewer_group"]["default"] == "users"
    assert {"group_name": "${var.viewer_group}", "level": "CAN_VIEW"} in bundle["permissions"]
    assert {"user_name": "${workspace.current_user.userName}", "level": "CAN_MANAGE"} in bundle["permissions"]
    # top-level only, so no target can drop it
    assert all("permissions" not in t for t in bundle["targets"].values())
    assert not any(p["level"] in ("CAN_MANAGE", "CAN_RUN") for p in bundle["permissions"] if "group_name" in p)


def test_report_task_publishes_the_markdown_notebook_outside_synced_files():
    job = load("patient_journey.job.yml")["resources"]["jobs"]["patient_journey_job"]
    params = [t for t in job["tasks"] if t["task_key"] == "data_quality_report"][0]["notebook_task"]["base_parameters"]
    assert params["report_notebook_dir"] == "${workspace.root_path}/reports"  # not under files/: deploys would delete it
    assert params["job_id"] == "{{job.id}}" and params["run_id"] == "{{job.run_id}}"


def test_data_is_not_synced_to_the_workspace():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert "data/**" in bundle["sync"]["exclude"]
    assert bundle["targets"]["prod"]["default"] is True
