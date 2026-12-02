"""Data quality report for the patient journey pipeline.

Pure functions only (SQL text and HTML rendering), so the report can be tested offline.
The data_quality_report notebook runs the queries and passes the rows in as dicts.

Metric rules, matching the Databricks event log query examples:
- flow_progress events carry per-batch metrics, so counts are SUMmed over the latest update.
- rows written = output rows + upserted rows (AUTO CDC / APPLY CHANGES flows such as
  patients_scd2 report their rows as upserted, not as output).
- failure rate = rows dropped by expectations / (rows written + rows dropped).
"""

from __future__ import annotations

import html
from datetime import datetime

PIPELINE_LABEL = "Patient Journey Tracking Pipeline"

TERMINAL_STATUSES = ("COMPLETED", "FAILED", "CANCELLED", "EXCLUDED", "SKIPPED", "STOPPED", "IDLE")

# Every query takes the event log table as the named parameter :event_log.
_LATEST_UPDATE = """
latest_update AS (
  SELECT origin.update_id AS update_id
  FROM IDENTIFIER(:event_log)
  WHERE event_type = 'create_update'
  ORDER BY timestamp DESC
  LIMIT 1
)"""

UPDATE_SQL = f"""
WITH {_LATEST_UPDATE}
SELECT
  MAX(origin.pipeline_name) AS pipeline_name,
  MAX(origin.pipeline_id) AS pipeline_id,
  MAX(origin.update_id) AS update_id,
  MAX(timestamp) AS last_event,
  MAX_BY(details:update_progress.state, timestamp) FILTER (WHERE event_type = 'update_progress') AS update_state,
  SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) AS error_count
FROM IDENTIFIER(:event_log)
WHERE origin.update_id IN (SELECT update_id FROM latest_update)
"""

FLOWS_SQL = f"""
WITH {_LATEST_UPDATE},
progress AS (
  SELECT
    origin.flow_name AS table_name,
    timestamp,
    details:flow_progress.status AS status,
    TRY_CAST(details:flow_progress.metrics.num_output_rows AS BIGINT) AS num_output_rows,
    TRY_CAST(details:flow_progress.metrics.num_upserted_rows AS BIGINT) AS num_upserted_rows,
    TRY_CAST(details:flow_progress.metrics.num_deleted_rows AS BIGINT) AS num_deleted_rows,
    TRY_CAST(details:flow_progress.data_quality.dropped_records AS BIGINT) AS dropped_records
  FROM IDENTIFIER(:event_log)
  WHERE event_type = 'flow_progress'
    AND origin.update_id IN (SELECT update_id FROM latest_update)
    AND origin.flow_name IS NOT NULL
    AND origin.flow_name != 'pipelines.flowTimeMetrics.missingFlowName'
)
SELECT
  table_name,
  MIN(CASE WHEN status IN ('STARTING', 'RUNNING', 'COMPLETED') THEN timestamp END) AS start_timestamp,
  MAX(CASE WHEN status IN ('STARTING', 'RUNNING', 'COMPLETED') THEN timestamp END) AS end_timestamp,
  MAX_BY(status, timestamp) FILTER (WHERE status IN {TERMINAL_STATUSES!r}) AS final_status,
  SUM(COALESCE(num_output_rows, 0)) AS output_records,
  SUM(COALESCE(num_upserted_rows, 0)) AS upserted_records,
  SUM(COALESCE(num_deleted_rows, 0)) AS deleted_records,
  SUM(COALESCE(dropped_records, 0)) AS dropped_records
FROM progress
GROUP BY table_name
ORDER BY table_name
"""

EXPECTATIONS_SQL = f"""
WITH {_LATEST_UPDATE},
results AS (
  SELECT EXPLODE(FROM_JSON(
    details:flow_progress.data_quality.expectations,
    'ARRAY<STRUCT<name: STRING, dataset: STRING, passed_records: BIGINT, failed_records: BIGINT>>'
  )) AS e
  FROM IDENTIFIER(:event_log)
  WHERE event_type = 'flow_progress'
    AND origin.update_id IN (SELECT update_id FROM latest_update)
)
SELECT
  e.dataset AS dataset,
  e.name AS expectation,
  SUM(e.passed_records) AS passed_records,
  SUM(e.failed_records) AS failed_records
FROM results
GROUP BY e.dataset, e.name
ORDER BY failed_records DESC, dataset, expectation
"""


def short_name(table_name: str | None) -> str:
    """`catalog.schema.table` -> `table`."""
    if not table_name:
        return "-"
    return table_name.split(".")[-1]


def written_records(flow: dict) -> int:
    """Rows a flow wrote: plain output rows plus rows upserted by CDC flows."""
    return (flow.get("output_records") or 0) + (flow.get("upserted_records") or 0)


def failure_rate_pct(output_records: int | None, dropped_records: int | None) -> float:
    """Share of rows dropped by expectations, as a percentage of rows seen."""
    written = output_records or 0
    dropped = dropped_records or 0
    seen = written + dropped
    return round(dropped / seen * 100, 2) if seen else 0.0


def failure_class(rate_pct: float, output_records: int | None) -> str:
    if rate_pct > 5:
        return "critical"
    if rate_pct > 1:
        return "warning"
    if rate_pct == 0 and (output_records or 0) > 0:
        return "success"
    return ""


def status_class(status: str | None) -> str:
    return {
        "COMPLETED": "status-completed",
        "FAILED": "status-failed",
        "RUNNING": "status-running",
    }.get(status or "", "status-other")


def duration_seconds(start, end) -> int | None:
    if start is None or end is None:
        return None
    return round((end - start).total_seconds())


NO_NEW_DATA_NOTE = (
    "Streaming tables only process new data: 0 written records on a completed table means nothing new "
    "arrived in this update (the materialized views are still recomputed)."
)


def has_idle_tables(flows: list[dict]) -> bool:
    return any(f.get("final_status") == "COMPLETED" and written_records(f) == 0 for f in flows)


def issues(flows: list[dict]) -> list[str]:
    """Plain-text findings: failed tables and tables dropping more than 5% of rows."""
    found = []
    for f in flows:
        name = short_name(f.get("table_name"))
        if f.get("final_status") == "FAILED":
            found.append(f"{name}: table processing failed")
            continue
        rate = failure_rate_pct(written_records(f), f.get("dropped_records"))
        if rate > 5:
            found.append(f"{name}: high failure rate ({rate}%), {f.get('dropped_records') or 0:,} records dropped")
    return found


def build_report_html(
    update: dict | None,
    flows: list[dict],
    expectations: list[dict],
    catalog: str,
    generated_at: datetime,
) -> str:
    e = lambda v: html.escape("" if v is None else str(v))  # noqa: E731

    info = [("Pipeline", PIPELINE_LABEL), ("Catalog", catalog), ("Generated", generated_at.strftime("%Y-%m-%d %H:%M:%S UTC"))]
    if update:
        info += [
            ("Pipeline ID", update.get("pipeline_id")),
            ("Update ID", update.get("update_id")),
            ("Update state", update.get("update_state") or "-"),
            ("Last event", update.get("last_event")),
            ("Errors logged", update.get("error_count") or 0),
        ]
    info_html = "".join(
        f'<div class="info-item"><span class="info-label">{e(k)}:</span> <span>{e(v)}</span></div>' for k, v in info
    )

    if flows:
        rows = []
        for f in flows:
            written = written_records(f)
            rate = failure_rate_pct(written, f.get("dropped_records"))
            dur = duration_seconds(f.get("start_timestamp"), f.get("end_timestamp"))
            rows.append(
                "<tr>"
                f"<td>{e(short_name(f.get('table_name')))}</td>"
                f'<td><span class="status-badge {status_class(f.get("final_status"))}">{e(f.get("final_status") or "-")}</span></td>'
                f"<td>{'-' if dur is None else dur}</td>"
                f"<td>{written:,}</td>"
                f"<td>{(f.get('dropped_records') or 0):,}</td>"
                f'<td class="{failure_class(rate, written)}">{rate}%</td>'
                "</tr>"
            )
        flows_html = (
            "<table><tr><th>Table</th><th>Status</th><th>Duration (sec)</th>"
            "<th>Written records</th><th>Dropped records</th><th>Failure rate (%)</th></tr>"
            + "".join(rows)
            + "</table>"
        )
        if has_idle_tables(flows):
            flows_html += f'<p style="color: #666;">{e(NO_NEW_DATA_NOTE)}</p>'
    else:
        flows_html = "<p>No data quality metrics available for the latest pipeline update.</p>"

    if expectations:
        exp_rows = "".join(
            "<tr>"
            f"<td>{e(short_name(x.get('dataset')))}</td>"
            f"<td>{e(x.get('expectation'))}</td>"
            f"<td>{(x.get('passed_records') or 0):,}</td>"
            f'<td class="{"warning" if (x.get("failed_records") or 0) else "success"}">{(x.get("failed_records") or 0):,}</td>'
            "</tr>"
            for x in expectations
        )
        exp_html = (
            "<table><tr><th>Table</th><th>Expectation</th><th>Passed</th><th>Failed</th></tr>" + exp_rows + "</table>"
        )
    else:
        exp_html = "<p>No expectation results recorded for the latest pipeline update.</p>"

    found = issues(flows)
    if found:
        rec_html = (
            '<p class="critical">Critical issues detected:</p><ul>'
            + "".join(f"<li>{e(x)}</li>" for x in found)
            + "</ul><p>Recommended actions:</p><ul>"
            "<li>Review the data quality constraints on the affected tables</li>"
            "<li>Check the source files for the failing records</li>"
            "<li>Adjust a constraint only if it is stricter than the business rule</li></ul>"
        )
    else:
        rec_html = '<p class="success">No critical issues detected in the pipeline update.</p>'

    return f"""<html>
<head>
<meta charset="utf-8">
<title>Data Quality Report - {e(PIPELINE_LABEL)}</title>
<style>
  body {{ font-family: Arial, sans-serif; margin: 20px; color: #333; }}
  h1 {{ color: #1f1f1f; border-bottom: 3px solid #ffb500; padding-bottom: 10px; }}
  h2 {{ color: #1f1f1f; margin-top: 24px; }}
  table {{ border-collapse: collapse; width: 100%; margin: 16px 0 28px; }}
  th, td {{ border: 1px solid #ddd; padding: 10px; text-align: left; }}
  th {{ background-color: #f2f2f2; }}
  tr:nth-child(even) {{ background-color: #fafafa; }}
  .warning {{ color: #b26a00; font-weight: bold; }}
  .critical {{ color: #c62828; font-weight: bold; }}
  .success {{ color: #2e7d32; font-weight: bold; }}
  .summary {{ background-color: #fff8e5; padding: 15px; border-radius: 5px; margin: 20px 0; }}
  .pipeline-info {{ display: flex; flex-wrap: wrap; }}
  .info-item {{ margin-right: 30px; margin-bottom: 10px; }}
  .info-label {{ font-weight: bold; color: #666; }}
  .status-badge {{ display: inline-block; padding: 4px 8px; border-radius: 4px; font-size: 12px; font-weight: bold; }}
  .status-completed {{ background-color: #dff0d8; color: #3c763d; }}
  .status-failed {{ background-color: #f2dede; color: #a94442; }}
  .status-running {{ background-color: #d9edf7; color: #31708f; }}
  .status-other {{ background-color: #fcf8e3; color: #8a6d3b; }}
</style>
</head>
<body>
<h1>Data Quality Report</h1>
<div class="summary"><div class="pipeline-info">{info_html}</div></div>
<h2>Tables</h2>
{flows_html}
<h2>Expectations</h2>
{exp_html}
<h2>Recommendations</h2>
{rec_html}
<p style="margin-top: 30px; font-size: 0.9em; color: #666;">
  Automated report from the {e(PIPELINE_LABEL)}. For questions, contact the Data Engineering team.
</p>
</body>
</html>
"""


# --- Markdown notebook: the same report as %md cells, readable without running anything ---------

STATUS_ICON = {"COMPLETED": "✅", "FAILED": "❌", "RUNNING": "🔄"}
NOTEBOOK_HEADER = "# Databricks notebook source"
CELL_BREAK = "# COMMAND ----------"


def md_cell(value) -> str:
    """Make a value safe inside a Markdown table cell."""
    text = "-" if value is None or value == "" else str(value)
    return text.replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ")


def build_report_markdown(
    update: dict | None,
    flows: list[dict],
    expectations: list[dict],
    catalog: str,
    generated_at: datetime,
    run_url: str | None = None,
) -> list[str]:
    """The report as Markdown, one string per notebook cell."""
    info = [("Pipeline", PIPELINE_LABEL), ("Catalog", catalog), ("Generated", generated_at.strftime("%Y-%m-%d %H:%M:%S UTC"))]
    if update:
        state = update.get("update_state") or "-"
        info += [
            ("Update state", f"{STATUS_ICON.get(state, '')} {state}".strip()),
            ("Pipeline ID", update.get("pipeline_id")),
            ("Update ID", update.get("update_id")),
            ("Errors logged", update.get("error_count") or 0),
        ]
    if run_url:
        info.append(("Job run", f"[open the run]({run_url})"))
    summary = "\n".join(
        ["# Data Quality Report", "", "| | |", "|---|---|"] + [f"| **{md_cell(k)}** | {md_cell(v) if k != 'Job run' else v} |" for k, v in info]
    )

    if flows:
        rows = []
        for f in flows:
            written = written_records(f)
            rate = failure_rate_pct(written, f.get("dropped_records"))
            flag = {"critical": " ❌", "warning": " ⚠️", "success": " ✅"}.get(failure_class(rate, written), "")
            dur = duration_seconds(f.get("start_timestamp"), f.get("end_timestamp"))
            status = f.get("final_status") or "-"
            rows.append(
                f"| {md_cell(short_name(f.get('table_name')))} | {STATUS_ICON.get(status, '')} {md_cell(status)} | "
                f"{'-' if dur is None else dur} | {written:,} | {(f.get('dropped_records') or 0):,} | {rate}%{flag} |"
            )
        tables = "\n".join(
            ["## Tables", "", "| Table | Status | Duration (sec) | Written records | Dropped records | Failure rate |",
             "|---|---|--:|--:|--:|--:|"] + rows
        )
        if has_idle_tables(flows):
            tables += f"\n\n_{NO_NEW_DATA_NOTE}_"
    else:
        tables = "## Tables\n\nNo data quality metrics available for the latest pipeline update."

    if expectations:
        exp = "\n".join(
            ["## Expectations", "", "| Table | Expectation | Passed | Failed |", "|---|---|--:|--:|"]
            + [
                f"| {md_cell(short_name(x.get('dataset')))} | {md_cell(x.get('expectation'))} | "
                f"{(x.get('passed_records') or 0):,} | {(x.get('failed_records') or 0):,}{' ⚠️' if x.get('failed_records') else ''} |"
                for x in expectations
            ]
        )
    else:
        exp = "## Expectations\n\nNo expectation results recorded for the latest pipeline update."

    found = issues(flows)
    if found:
        recs = "\n".join(
            ["## Recommendations", "", "❌ **Critical issues detected:**", ""]
            + [f"- {md_cell(x)}" for x in found]
            + ["", "Recommended actions:", "",
               "- Review the data quality constraints on the affected tables",
               "- Check the source files for the failing records",
               "- Adjust a constraint only if it is stricter than the business rule"]
        )
    else:
        recs = "## Recommendations\n\n✅ No critical issues detected in the pipeline update."
    return [summary, tables, exp, recs]


def build_report_notebook(markdown_cells: list[str], html_path: str) -> str:
    """Databricks source notebook: the report as %md cells, then a cell that loads the full HTML."""
    intro = (
        "**Generated by the data quality report task on every job run, and overwritten each time.** "
        "Open it to read the latest report; nothing needs to run. "
        f"The styled HTML version is `{html_path}`: run the last cell to show it here "
        "(needs permission to run notebooks and to read that volume)."
    )

    def md(text: str) -> str:
        return "\n".join(["# MAGIC %md"] + [f"# MAGIC {line}".rstrip() for line in text.splitlines()])

    cells = [md(c) for c in markdown_cells] + [
        md(intro),
        f"# Load and render the full HTML report from the volume\ndisplayHTML(open({html_path!r}, encoding=\"utf-8\").read())",
    ]
    return NOTEBOOK_HEADER + "\n" + f"\n\n{CELL_BREAK}\n\n".join(cells) + "\n"
