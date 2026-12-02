# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality report: Patient journey pipeline
# MAGIC
# MAGIC Reads the pipeline event log for the latest update, renders an HTML report (tables, expectations,
# MAGIC recommendations), shows it here and saves it to the landing volume as
# MAGIC `reports/dq_report_<update_id>.html` and `reports/latest.html`. It also publishes the notebook
# MAGIC `reports/<report_name>` (default `data_quality_report_latest`): the same report as Markdown cells, so
# MAGIC anyone with read access can open it without running anything.
# MAGIC
# MAGIC The job runs this task after the pipeline task whatever its outcome (`run_if: ALL_DONE`), so a
# MAGIC failed update still gets a report. The SQL and HTML live in `dq_report.py` next to this notebook.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("event_log_table", "", "Event log table")
dbutils.widgets.text("report_dir", "", "Report folder (UC Volume path)")
dbutils.widgets.text("report_notebook_dir", "", "Workspace folder for the Markdown report notebook")
dbutils.widgets.text("report_name", "data_quality_report_latest", "Name of the Markdown report notebook")
dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("run_id", "", "Job run ID")

catalog = dbutils.widgets.get("catalog")
event_log_table = dbutils.widgets.get("event_log_table") or f"{catalog}.logs.event_log_patient_journey"
report_dir = dbutils.widgets.get("report_dir")
report_notebook_dir = dbutils.widgets.get("report_notebook_dir")
report_name = dbutils.widgets.get("report_name") or "data_quality_report_latest"
job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")

# COMMAND ----------

import os
import sys
from datetime import datetime, timezone

# Make the sibling dq_report.py importable whatever the working directory is.
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, os.path.dirname(f"/Workspace{notebook_path}"))

from dq_report import (
    EXPECTATIONS_SQL,
    FLOWS_SQL,
    PIPELINE_LABEL,
    UPDATE_SQL,
    build_report_html,
    build_report_markdown,
    build_report_notebook,
    issues,
)

args = {"event_log": event_log_table}
update_rows = [r.asDict() for r in spark.sql(UPDATE_SQL, args).collect()]
update = update_rows[0] if update_rows and update_rows[0].get("update_id") else None
flows = [r.asDict() for r in spark.sql(FLOWS_SQL, args).collect()]
expectations = [r.asDict() for r in spark.sql(EXPECTATIONS_SQL, args).collect()]

generated_at = datetime.now(timezone.utc)
html_report = build_report_html(update, flows, expectations, catalog, generated_at)
displayHTML(html_report)

# COMMAND ----------

if report_dir:
    os.makedirs(report_dir, exist_ok=True)
    name = f"dq_report_{update['update_id']}.html" if update else "dq_report_no_update.html"
    for file_name in (name, "latest.html"):
        with open(os.path.join(report_dir, file_name), "w", encoding="utf-8") as fh:
            fh.write(html_report)
    print(f"Report saved to {report_dir}/{name} and {report_dir}/latest.html")

# COMMAND ----------

# Publish the report as a Markdown notebook in report_notebook_dir (the lab passes the participant's
# reports folder, outside the lab folder). It inherits that folder's permissions.
if report_notebook_dir:
    import base64

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.workspace import ImportFormat, Language

    w = WorkspaceClient()
    run_url = f"{w.config.host.rstrip('/')}/jobs/{job_id}/runs/{run_id}" if job_id and run_id else None
    cells = build_report_markdown(update, flows, expectations, catalog, generated_at, run_url)
    source = build_report_notebook(cells, os.path.join(report_dir or "<report_dir>", "latest.html"))
    notebook = f"{report_notebook_dir.rstrip('/')}/{report_name}"
    w.workspace.mkdirs(report_notebook_dir)
    w.workspace.import_(
        path=notebook,
        content=base64.b64encode(source.encode("utf-8")).decode("ascii"),
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )
    print(f"Report notebook published: {notebook}")

# COMMAND ----------

print(f"Pipeline: {PIPELINE_LABEL}")
print(f"Catalog: {catalog}")
print(f"Event log: {event_log_table}")
print(f"Update state: {update.get('update_state') if update else 'no update found'}")
for line in issues(flows):
    print(f"ISSUE {line}")
