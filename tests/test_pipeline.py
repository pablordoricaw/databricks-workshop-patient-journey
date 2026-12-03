"""The pipeline solution: the tables, expectations and change flow each layer declares (offline, read from the code).

The report, the README and the lab's result queries depend on these names, so they are pinned here. This reads
solutions/, so it is maintainer-only (MAINTAINER_ONLY in the Makefile); test_skeleton.py checks the skeleton
declares the same tables."""

import pytest

import lab_helpers as lh
import pipeline_code as pc


def layer(prefix):
    files = [p for p in pc.pipeline_files(pc.SOLUTIONS_DIR) if p.name.startswith(prefix)]
    assert len(files) == 1, f"expected one {prefix}* file, found {files}"
    return pc.parse(files[0])


def test_bronze_declares_the_two_raw_streaming_tables():
    assert pc.datasets(layer("01_bronze")) == {
        "patients_bronze": {"kind": "streaming_table", "expectations": {}},
        "conditions_bronze": {"kind": "streaming_table", "expectations": {}},
    }


def test_silver_types_and_checks_the_data_and_keeps_the_patient_history():
    assert pc.datasets(layer("02_silver")) == {
        "patients_silver": {
            "kind": "streaming_table",
            "expectations": {
                "valid_patient_id": "drop", "valid_gender": "drop",  # 8 sample patients fail valid_gender
                "valid_birthdate": "warn", "valid_lifespan": "warn",
            },
        },
        "conditions_silver": {
            "kind": "streaming_table",
            "expectations": {"valid_patient_id": "drop", "valid_condition_description": "drop", "valid_start_date": "warn"},
        },
        "patients_scd2": {
            "kind": "streaming_table",
            "expectations": {},
            "auto_cdc": {"source": "patients_silver", "keys": ["patient_id"], "sequence_by": "file_time",
                         "except_columns": ["ingestion_time", "file_time"], "scd_type": 2},
        },
    }


def test_the_patient_history_is_ordered_by_when_each_patient_file_arrived():
    # A full refresh reads every file again in one batch, so ingestion_time would be the same for a patient's old and
    # new record. The file's arrival time is read from the file each time, so the change batch still comes last.
    columns = pc.declared_columns(layer("02_silver"))
    assert {"ingestion_time", "file_time"} <= set(columns["patients_silver"])
    assert not {"ingestion_time", "file_time"} & set(columns["patients_scd2"])


def test_gold_declares_the_two_materialized_views():
    assert pc.datasets(layer("03_gold")) == {
        "patients_conditions": {"kind": "materialized_view", "expectations": {}},
        "active_conditions_summary": {"kind": "materialized_view", "expectations": {}},
    }


@pytest.mark.parametrize("path", pc.pipeline_files(pc.SOLUTIONS_DIR), ids=lambda p: p.name)
def test_pipeline_files_only_declare_datasets(path):
    # The pipeline runs each file again while planning an update, so anything else would run again too.
    assert pc.top_level_actions(pc.parse(path)) == []


def test_lab_check_expects_the_expectations_the_solutions_declare():
    declared = {table: set(d["expectations"]) for path in pc.pipeline_files(pc.SOLUTIONS_DIR)
                for table, d in pc.datasets(pc.parse(path)).items() if d["expectations"]}
    assert {t: set(names) for t, names in lh.EXPECTED_EXPECTATIONS.items()} == declared
