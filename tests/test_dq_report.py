"""Data quality report: metric rules and HTML rendering (offline)."""

from datetime import datetime, timedelta

import dq_report as r

T0 = datetime(2026, 11, 30, 10, 0, 0)


def flow(name, status="COMPLETED", out=100, dropped=0, secs=12):
    return {
        "table_name": f"clinical_data.silver.{name}",
        "final_status": status,
        "output_records": out,
        "dropped_records": dropped,
        "start_timestamp": T0,
        "end_timestamp": T0 + timedelta(seconds=secs),
    }


def test_failure_rate_counts_dropped_rows_against_all_rows_seen():
    # 8 dropped of 23,461 seen (23,453 written), the valid_gender drop in the sample data
    assert r.failure_rate_pct(23_453, 8) == 0.03
    assert r.failure_rate_pct(95, 5) == 5.0
    assert r.failure_rate_pct(0, 0) == 0.0
    assert r.failure_rate_pct(None, None) == 0.0
    assert r.failure_rate_pct(0, 10) == 100.0


def test_failure_class_thresholds():
    assert r.failure_class(5.01, 10) == "critical"
    assert r.failure_class(5.0, 10) == "warning"
    assert r.failure_class(1.0, 10) == ""
    assert r.failure_class(0.0, 10) == "success"
    assert r.failure_class(0.0, 0) == ""


def test_issues_lists_failed_and_high_drop_tables_only():
    found = r.issues([flow("ok"), flow("broken", status="FAILED", out=0), flow("lossy", out=90, dropped=10)])
    assert found == ["broken: table processing failed", "lossy: high failure rate (10.0%), 10 records dropped"]


def test_report_renders_tables_expectations_and_update_state():
    update = {"pipeline_id": "p-1", "update_id": "u-1", "update_state": "COMPLETED", "last_event": T0, "error_count": 0}
    exps = [
        {"dataset": "patients_silver", "expectation": "valid_gender", "passed_records": 23_453, "failed_records": 8},
        {"dataset": "patients_silver", "expectation": "valid_birthdate", "passed_records": 23_453, "failed_records": 0},
    ]
    out = r.build_report_html(update, [flow("patients_silver", out=23_453, dropped=8)], exps, "clinical_data", T0)
    assert "Patient Journey Tracking Pipeline" in out
    assert "<td>patients_silver</td>" in out
    assert "23,453" in out and "0.03%" in out
    assert "valid_gender" in out and "<td>12</td>" in out
    assert "Update state:</span> <span>COMPLETED" in out
    assert "No critical issues detected" in out


def test_report_for_failed_update_shows_the_failure():
    out = r.build_report_html(
        {"pipeline_id": "p", "update_id": "u", "update_state": "FAILED"},
        [flow("patients_silver", status="FAILED", out=0)],
        [],
        "c",
        T0,
    )
    assert "status-failed" in out
    assert "patients_silver: table processing failed" in out
    assert "No expectation results recorded" in out


def test_report_without_any_update_still_renders():
    out = r.build_report_html(None, [], [], "c", T0)
    assert "No data quality metrics available" in out
    assert "Pipeline ID" not in out


def test_report_escapes_values():
    out = r.build_report_html(None, [flow("<script>x</script>")], [], "<b>cat</b>", T0)
    assert "<script>" not in out and "&lt;script&gt;" in out
    assert "&lt;b&gt;cat&lt;/b&gt;" in out


def test_missing_timestamps_and_status_do_not_break_rendering():
    f = flow("t")
    f.update(start_timestamp=None, final_status=None, output_records=None, dropped_records=None)
    out = r.build_report_html(None, [f], [], "c", T0)
    assert "<td>-</td>" in out and "status-other" in out


def test_queries_take_the_event_log_as_a_parameter_and_sum_per_batch_metrics():
    for sql in (r.UPDATE_SQL, r.FLOWS_SQL, r.EXPECTATIONS_SQL):
        assert "IDENTIFIER(:event_log)" in sql
        assert "{" not in sql.replace("{{", "")  # no unformatted placeholders left
    assert "SUM(COALESCE(dropped_records, 0))" in r.FLOWS_SQL
    assert "MAX(COALESCE(" not in r.FLOWS_SQL
    assert "('COMPLETED', 'FAILED'" in r.FLOWS_SQL


def test_cdc_flows_count_upserted_rows_as_written():
    # patients_scd2 (APPLY CHANGES) reports num_upserted_rows, not num_output_rows (seen live)
    scd2 = flow("patients_scd2", out=0)
    scd2["upserted_records"] = 23_453
    assert r.written_records(scd2) == 23_453
    out = r.build_report_html(None, [scd2], [], "c", T0)
    assert "<td>patients_scd2</td>" in out and "<td>23,453</td>" in out and 'class="success">0.0%' in out


def _sample():
    update = {"pipeline_id": "p-1", "update_id": "u-1", "update_state": "COMPLETED", "error_count": 0}
    flows = [flow("patients_silver", out=23_453, dropped=8), flow("patients|odd", status="FAILED", out=0)]
    exps = [{"dataset": "patients_silver", "expectation": "valid_gender", "passed_records": 23_453, "failed_records": 8}]
    return update, flows, exps


def test_markdown_report_has_the_same_content_as_the_html_report():
    update, flows, exps = _sample()
    cells = r.build_report_markdown(update, flows, exps, "clinical_data", T0, "https://ws/jobs/1/runs/2")
    text = "\n".join(cells)
    assert cells[0].startswith("# Data Quality Report") and "✅ COMPLETED" in cells[0]
    assert "[open the run](https://ws/jobs/1/runs/2)" in cells[0]
    assert "| patients_silver | ✅ COMPLETED | 12 | 23,453 | 8 | 0.03% |" in text
    assert "| valid_gender | 23,453 | 8 ⚠️ |" in text
    assert "patients\\|odd: table processing failed" in text  # pipe escaped, table not broken
    assert "Critical issues detected" in cells[-1]


def test_markdown_report_without_an_update():
    cells = r.build_report_markdown(None, [], [], "c", T0)
    assert "No data quality metrics available" in cells[1] and "No expectation results" in cells[2]
    assert "Update state" not in cells[0] and "Job run" not in cells[0]


def test_report_notebook_is_a_databricks_source_notebook_with_md_cells_and_a_load_cell():
    update, flows, exps = _sample()
    src = r.build_report_notebook(r.build_report_markdown(update, flows, exps, "c", T0), "/Volumes/c/raw/landing/reports/latest.html")
    assert src.startswith("# Databricks notebook source\n")
    cells = src.split("\n\n# COMMAND ----------\n\n")
    assert len(cells) == 6  # 4 report cells, the note, the load cell
    for cell in cells[1:5]:
        assert all(line.startswith("# MAGIC") for line in cell.strip().splitlines())
    assert cells[0].splitlines()[1] == "# MAGIC %md"
    assert "displayHTML(open('/Volumes/c/raw/landing/reports/latest.html'" in cells[-1]
    compile(cells[-1].replace("displayHTML", "print"), "load-cell", "exec")  # valid Python


def test_note_explains_zero_rows_on_an_update_without_new_files():
    idle = [flow("patients_bronze", out=0), flow("active_conditions_summary", out=26_471)]
    assert r.NO_NEW_DATA_NOTE in r.build_report_html(None, idle, [], "c", T0)
    assert r.NO_NEW_DATA_NOTE in r.build_report_markdown(None, idle, [], "c", T0)[1]
    busy = [flow("patients_bronze", out=23_461)]
    assert r.NO_NEW_DATA_NOTE not in r.build_report_html(None, busy, [], "c", T0)
    assert r.NO_NEW_DATA_NOTE not in r.build_report_markdown(None, busy, [], "c", T0)[1]
