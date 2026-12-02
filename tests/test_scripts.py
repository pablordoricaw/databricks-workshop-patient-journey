"""init.sh / teardown.sh: syntax, help, and the dry-run plan (offline, no Databricks calls)."""

import subprocess

from conftest import ROOT


def sh(*args):
    return subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=60)


def test_scripts_parse():
    for script in ("init.sh", "teardown.sh"):
        assert sh("bash", "-n", script).returncode == 0, script


def test_help():
    out = sh("./init.sh", "--help")
    assert out.returncode == 0 and "--load-delta" in out.stdout and "--schema-prefix" in out.stdout


def test_dry_run_plan_for_a_shared_catalog():
    out = sh("./init.sh", "--dry-run", "--profile", "TEST", "--catalog", "shared_cat", "--schema-prefix", "cdp_")
    assert out.returncode == 0, out.stderr
    text = out.stdout
    assert "databricks bundle deploy -t prod --var catalog=shared_cat --var viewer_group=users --var schema_prefix=cdp_ --profile TEST" in text
    assert "/Volumes/shared_cat/cdp_raw/landing" in text
    # folders are created before the first copy (fs cp does not create them in a volume)
    for folder in ("patients", "conditions"):
        mk = text.index(f"$ databricks fs mkdir dbfs:/Volumes/shared_cat/cdp_raw/landing/{folder} --profile TEST")
        assert mk < text.index(f"landing/{folder}/{folder}-00000.csv.gz")
    assert text.count("$ databricks fs cp ") == 16  # 8 patient + 8 condition files
    assert "patients_delta" not in text
    assert "databricks bundle run -t prod --var catalog=shared_cat --var viewer_group=users --var schema_prefix=cdp_ patient_journey_job --profile TEST" in text


def test_dry_run_load_delta_uploads_only_the_change_batch():
    out = sh("./init.sh", "--dry-run", "--load-delta", "--catalog", "c")
    assert out.returncode == 0, out.stderr
    assert out.stdout.count("$ databricks fs cp ") == 1
    assert "data/patients_delta/" in out.stdout
    assert "bundle deploy" in out.stdout and "catalogs get" not in out.stdout


def test_dry_run_no_run_skips_the_job():
    out = sh("./init.sh", "--dry-run", "--no-run")
    assert out.returncode == 0 and "bundle run" not in out.stdout
    assert "catalog=clinical_data" in out.stdout


def test_read_only_access_step_runs_by_default_for_all_users():
    out = sh("./init.sh", "--dry-run", "--no-run")
    assert "Read-only access for workspace group 'users'" in out.stdout
    assert "--var viewer_group=users" in out.stdout


def test_viewer_group_can_be_changed():
    out = sh("./init.sh", "--dry-run", "--no-run", "--viewer-group", "Data Engineers")
    assert out.returncode == 0, out.stderr
    assert "--var viewer_group=Data Engineers" in out.stdout
    assert "Read-only access for workspace group 'Data Engineers'" in out.stdout
    assert sh("./init.sh", "--dry-run", "--viewer-group", "a,b").returncode == 1


def test_bad_input_is_rejected():
    assert sh("./init.sh", "--dry-run", "--catalog", "bad-name").returncode == 1
    assert sh("./init.sh", "--dry-run", "--target", "staging").returncode == 1
    assert sh("./init.sh", "--bogus").returncode == 1
