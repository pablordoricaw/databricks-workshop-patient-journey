# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality report: Patient journey pipeline
# MAGIC
# MAGIC Reads the pipeline event log for the latest update, renders an HTML report (tables, expectations,
# MAGIC recommendations), shows it here and saves it to the landing volume as
# MAGIC `reports/dq_report_<update_id>.html` and `reports/latest.html`. It also writes the same report as a
# MAGIC Markdown file to `report_markdown_path` (the lab passes `out/reports/DATA_QUALITY_REPORT.md` in your lab
# MAGIC folder), which anyone with read access can open without running anything.
# MAGIC
# MAGIC The job runs this task after the pipeline task whatever its outcome (`run_if: ALL_DONE`), so a
# MAGIC failed update still gets a report. The SQL and HTML live in `dq_report.py` next to this notebook.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("event_log_table", "", "Event log table")
dbutils.widgets.text("report_dir", "", "Report folder (UC Volume path)")
dbutils.widgets.text("report_markdown_path", "", "Workspace path of the Markdown report file")
dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("run_id", "", "Job run ID")

catalog = dbutils.widgets.get("catalog")
event_log_table = dbutils.widgets.get("event_log_table") or f"{catalog}.logs.event_log_patient_journey"
report_dir = dbutils.widgets.get("report_dir")
report_markdown_path = dbutils.widgets.get("report_markdown_path")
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
    build_report_file,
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

# Write the report as a Markdown file to report_markdown_path, overwriting the last run's. It inherits the
# permissions of the folder it is in.
if report_markdown_path:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.workspace import ImportFormat

    w = WorkspaceClient()
    run_url = f"{w.config.host.rstrip('/')}/jobs/{job_id}/runs/{run_id}" if job_id and run_id else None
    sections = build_report_markdown(update, flows, expectations, catalog, generated_at, run_url)
    markdown = build_report_file(sections, os.path.join(report_dir or "<report_dir>", "latest.html"))
    w.workspace.mkdirs(os.path.dirname(report_markdown_path))
    # AUTO keeps a .md a plain workspace file: only .ipynb, or source files with the notebook header, become notebooks.
    w.workspace.upload(report_markdown_path, markdown.encode("utf-8"), format=ImportFormat.AUTO, overwrite=True)
    print(f"Markdown report written: {report_markdown_path}")

# COMMAND ----------

print(f"Pipeline: {PIPELINE_LABEL}")
print(f"Catalog: {catalog}")
print(f"Event log: {event_log_table}")
print(f"Update state: {update.get('update_state') if update else 'no update found'}")
for line in issues(flows):
    print(f"ISSUE {line}")
