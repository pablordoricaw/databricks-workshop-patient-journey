"""Sample data: shape and the quirks the pipeline has to handle (offline)."""

import gzip
from datetime import date

import pytest

import expected_counts as ec
from conftest import ROOT

TODAY = date(2026, 11, 30)


@pytest.fixture(scope="module")
def counts():
    return ec.compute(TODAY)


def header(folder):
    path = sorted((ROOT / "data" / folder).glob("*.csv.gz"))[0]
    with gzip.open(path, "rt") as fh:
        return [c.strip('"') for c in fh.readline().strip().split(",")]


def test_files_carry_every_column_the_pipeline_reads():
    for folder in ("patients", "patients_delta"):
        assert {"Id", "BIRTHDATE", "DEATHDATE", "FIRST", "LAST", "CITY", "STATE", "GENDER"} <= set(header(folder))
    assert {"START", "STOP", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"} <= set(header("conditions"))


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("2001-02-18", date(2001, 2, 18)),
        ("7/31/39", date(1939, 7, 31)),   # two-digit year after today -> previous century
        ("11/24/18", date(2018, 11, 24)),
        ("11/9/94", date(1994, 11, 9)),
        ("2/29/40", date(1940, 2, 29)),
        ("", None),
        ("not a date", None),
    ],
)
def test_patient_date_rule(raw, expected):
    assert ec.parse_patient_date(raw, TODAY) == expected


def test_every_birthdate_parses_with_the_new_rule(counts):
    assert counts["silver"]["birthdate_null"] == 0


def test_base_patient_files_use_iso_dates_only():
    # patients-00007 was restored from the source repository history (the copy there had been
    # re-saved with M/d/yy dates and truncated numbers).
    for r in ec.read_rows("patients"):
        assert ec.original_cast(r["BIRTHDATE"]) is not None, r["Id"]
        assert not r["DEATHDATE"] or ec.original_cast(r["DEATHDATE"]) is not None, r["Id"]


def test_the_8_planted_gender_values_sit_in_one_file():
    odd = []
    for path in sorted((ROOT / "data" / "patients").glob("*.csv.gz")):
        with gzip.open(path, "rt") as fh:
            odd += [(path.name, line.split(",")[14]) for line in fh if ',"Male",' in line or ',"Female",' in line]
    assert len(odd) == 8 and {name for name, _ in odd} == {"patients-00007.csv.gz"}


def test_change_batch_dates_parse_to_the_same_dates_as_the_base_records():
    base = {r["Id"]: r for r in ec.read_rows("patients")}
    for r in ec.read_rows("patients_delta"):
        assert "/" in r["BIRTHDATE"]  # the change batch arrives as M/d/yy
        assert str(ec.parse_patient_date(r["BIRTHDATE"], TODAY)) == base[r["Id"]]["BIRTHDATE"]
        if r["DEATHDATE"]:
            assert str(ec.parse_patient_date(r["DEATHDATE"], TODAY)) == base[r["Id"]]["DEATHDATE"]


def test_no_lifespan_violations(counts):
    assert counts["silver"]["lifespan_violations"] == 0


def test_expected_layer_counts(counts):
    assert counts["bronze"] == {"patients_bronze": 23_461, "conditions_bronze": 1_222_410}
    s = counts["silver"]
    assert s["patients_silver"] == 23_453
    assert s["dropped_valid_gender"] == 8
    assert s["gender_values_dropped"] == {"Male": 5, "Female": 3}
    assert s["conditions_active"] == 228_607
    assert counts["after_load_delta"]["patients_scd2_closed"] == 4


def test_delta_batch_updates_existing_patients_only():
    import csv, io

    base = {r["Id"] for r in ec.read_rows("patients")}
    delta = ec.read_rows("patients_delta")
    assert len(delta) == 4 and all(r["Id"] in base for r in delta)


def test_the_counts_lab_check_expects_are_the_ones_the_sample_data_gives(counts):
    # lab_helpers can't read 1.2 million rows in the notebook each time, so it keeps them as a constant.
    import lab_helpers as lh

    assert lh.EXPECTED_COUNTS == ec.lab_check_counts(counts)
