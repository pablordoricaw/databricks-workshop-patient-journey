"""The Vocareum courseware: the content ZIP from a release, the manifest, and the upload. Maintainer-only."""

import base64
import io
import json
import subprocess
import uuid
import zipfile

import pytest

import vocareum
from conftest import ROOT, makefile_list


def test_the_newest_stable_release_tag_is_picked():
    tags = ["v1.0.0", "v1.1.0-rc.1", "v1.0.1", "foo", "v0.9.10", "1.2.0"]
    assert vocareum.latest_stable(tags) == "v1.0.1"


def test_versions_compare_as_numbers_not_text():
    assert vocareum.latest_stable(["v1.9.0", "v1.10.0"]) == "v1.10.0"


def test_without_a_stable_release_there_is_nothing_to_package():
    with pytest.raises(vocareum.CoursewareError, match="no stable release tag"):
        vocareum.latest_stable(["v1.0.0-rc.1", "foo"])


# The content ZIP: the files of one release, under the lab folder's name.


def git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


@pytest.fixture(scope="module")
def repo(tmp_path_factory):
    """A repository whose tag v1.0.0 holds a release and whose tag v0.0.1-dev still holds solutions/."""
    tmp_path = tmp_path_factory.mktemp("repo")
    git(tmp_path, "init", "-q")
    git(tmp_path, "config", "user.email", "test@example.com")
    git(tmp_path, "config", "user.name", "test")
    for path, text in {"README.md": "# lab\n", "lab/patient_journey_lab.py": "# Databricks notebook source\n", "data/p.csv": "a\n"}.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text(text)
    (tmp_path / "solutions").mkdir()
    (tmp_path / "solutions" / "answer.py").write_text("x = 1\n")
    git(tmp_path, "add", "-A")
    git(tmp_path, "commit", "-q", "-m", "dev")
    git(tmp_path, "tag", "v0.0.1-dev")
    git(tmp_path, "rm", "-q", "-r", "solutions")
    git(tmp_path, "commit", "-q", "-m", "release")
    git(tmp_path, "tag", "v1.0.0")
    (tmp_path / "later.txt").write_text("not released\n")
    git(tmp_path, "add", "-A")
    git(tmp_path, "commit", "-q", "-m", "after the release")
    (tmp_path / "uncommitted.txt").write_text("not committed\n")
    return tmp_path


def files_in(zip_bytes):
    return sorted(n for n in zipfile.ZipFile(io.BytesIO(zip_bytes)).namelist() if not n.endswith("/"))


def test_the_content_zip_holds_exactly_the_release_files_under_the_lab_folder(repo):
    content = vocareum.content_zip(repo, "v1.0.0", maintainer_only=["solutions", "Makefile"])
    assert files_in(content) == [
        "databricks-workshop-patient-journey/README.md",
        "databricks-workshop-patient-journey/data/p.csv",
        "databricks-workshop-patient-journey/lab/patient_journey_lab.py",
    ]
    assert zipfile.ZipFile(io.BytesIO(content)).read("databricks-workshop-patient-journey/README.md") == b"# lab\n"


def test_a_tag_that_still_holds_maintainer_only_files_is_refused(repo):
    with pytest.raises(vocareum.CoursewareError, match="solutions"):
        vocareum.content_zip(repo, "v0.0.1-dev", maintainer_only=["solutions", "Makefile"])


# The manifest: a fresh GUID tells Vocareum the content changed, so it sets up the workspace again.


def test_every_manifest_gets_a_fresh_uuid4_and_keeps_the_rest_of_the_template():
    first, second = json.loads(vocareum.manifest()), json.loads(vocareum.manifest())
    assert first["guid"] != second["guid"]
    assert uuid.UUID(first["guid"]).version == 4
    assert {k: v for k, v in first.items() if k != "guid"} == {"version": "Manifest", "origId": -1, "name": "manifest.mf"}


# The deploy: the part settings, then the courseware, through Vocareum's API.

PART_PATH = "courses/242943/assignments/6082582/parts/6082583"
PART = {"id": "6082583", "name": "Lab", "labtype": "Databricks", "databricks_maxusers": "250", "session_length": "300", "endlab": "stop"}


class FakeVocareum:
    def __init__(self, fail_on=None):
        self.calls, self.fail_on = [], fail_on

    def __call__(self, method, path, body=None):
        self.calls.append((method, path, body))
        if (method, len(self.calls)) == (self.fail_on or (None, None)):
            return {"error": {"message": "Missing parameter"}}
        return {"status": "success", "parts": [dict(PART)]} if method == "GET" else {"status": "success"}


def uploaded(fake):
    """The courseware ZIP in the fake's upload PUT."""
    return zipfile.ZipFile(io.BytesIO(base64.b64decode(fake.calls[2][2]["content"][0]["zipcontent"])))


def release(repo):
    return vocareum.content_zip(repo, "v1.0.0", maintainer_only=["solutions"])


def test_a_deploy_updates_the_part_settings_then_uploads_the_courseware(repo):
    fake = FakeVocareum()
    vocareum.deploy(release(repo), send=fake, log=lambda *_: None)

    assert [(m, p) for m, p, _ in fake.calls] == [("GET", PART_PATH), ("PUT", PART_PATH), ("PUT", PART_PATH)]
    settings = fake.calls[1][2]
    assert settings == {**PART, "databricks_maxusers": "100", "session_length": "180", "endlab": "terminate", "update": 1}

    upload = fake.calls[2][2]
    assert upload["update"] == 1
    [content] = upload["content"]
    assert (content["target"], content["reset"]) == ("private", 1)
    courseware = uploaded(fake)
    assert sorted(courseware.namelist()) == [
        "courseware/config.json",
        "courseware/databricks-workshop-patient-journey-content.zip",
        "courseware/manifest.mf",
    ]
    assert courseware.read("courseware/databricks-workshop-patient-journey-content.zip") == release(repo)
    assert uuid.UUID(json.loads(courseware.read("courseware/manifest.mf"))["guid"]).version == 4
    config = json.loads(courseware.read("courseware/config.json"))
    assert config["content"]["folder"] == "databricks-workshop-patient-journey"
    assert config["user_config"]["catalog"] == "USERNAME"


def test_each_deploy_sends_a_new_manifest_guid(repo):
    guids = []
    for _ in range(2):
        fake = FakeVocareum()
        vocareum.deploy(release(repo), send=fake, log=lambda *_: None)
        guids.append(json.loads(uploaded(fake).read("courseware/manifest.mf"))["guid"])
    assert guids[0] != guids[1]


def test_a_content_zip_without_the_entry_notebook_is_refused_before_anything_is_sent(tmp_path, monkeypatch):
    monkeypatch.setitem(vocareum.CONFIG["content"], "entry", "lab/patient_journey_lab")
    git(tmp_path, "init", "-q")
    (tmp_path / "README.md").write_text("# no lab notebook\n")
    git(tmp_path, "add", "-A")
    git(tmp_path, "-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "x")
    git(tmp_path, "tag", "v1.0.0")
    fake = FakeVocareum()
    with pytest.raises(vocareum.CoursewareError, match="lab/patient_journey_lab"):
        vocareum.deploy(release(tmp_path), send=fake, log=lambda *_: None)
    assert fake.calls == []


def test_a_vocareum_error_stops_the_deploy_before_the_upload(repo):
    fake = FakeVocareum(fail_on=("PUT", 2))
    with pytest.raises(vocareum.CoursewareError, match="Missing parameter"):
        vocareum.deploy(release(repo), send=fake, log=lambda *_: None)
    assert len(fake.calls) == 2


def test_a_dry_run_sends_nothing_and_shows_what_it_would_send(repo):
    lines = []

    def no_network(*_):
        raise AssertionError("a dry run must not call Vocareum")

    vocareum.deploy(release(repo), send=no_network, dry_run=True, log=lines.append)
    shown = "\n".join(lines)
    for expected in [PART_PATH, '"session_length": "180"', '"databricks_maxusers": "100"', '"endlab": "terminate"',
                     "courseware/manifest.mf", "courseware/databricks-workshop-patient-journey-content.zip", "target private"]:
        assert expected in shown


def test_without_an_entry_notebook_any_lab_files_are_accepted(tmp_path, monkeypatch):
    monkeypatch.delitem(vocareum.CONFIG["content"], "entry", raising=False)
    git(tmp_path, "init", "-q")
    (tmp_path / "README.md").write_text("# no lab notebook\n")
    git(tmp_path, "add", "-A")
    git(tmp_path, "-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "x")
    git(tmp_path, "tag", "v1.0.0")
    fake = FakeVocareum()
    vocareum.deploy(release(tmp_path), send=fake, log=lambda *_: None)
    assert "courseware/config.json" in uploaded(fake).namelist()


def test_the_entry_notebook_ships_in_the_lab_files():
    entry = json.loads((vocareum.COURSEWARE / "config.json").read_text())["content"].get("entry")
    if entry is None:
        pytest.skip("config.json sets no entry notebook: Vocareum opens the workspace")
    tracked = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    assert f"{entry}.py" in tracked
    assert not any(entry == s or entry.startswith(f"{s}/") for s in makefile_list("MAINTAINER_ONLY"))


# The build: the courseware for a manual upload in Vocareum's UI, or for the API upload.

COURSEWARE_FILES = ["config.json", "databricks-workshop-patient-journey-content.zip", "manifest.mf"]


def test_a_manual_build_writes_the_three_courseware_files_as_they_are(repo, tmp_path):
    out = vocareum.build(release(repo), "manual", tmp_path)
    assert out == tmp_path / "manual" / "courseware"
    assert sorted(p.name for p in out.iterdir()) == COURSEWARE_FILES
    assert (out / "databricks-workshop-patient-journey-content.zip").read_bytes() == release(repo)
    assert uuid.UUID(json.loads((out / "manifest.mf").read_text())["guid"]).version == 4
    assert json.loads((out / "config.json").read_text())["content"]["folder"] == "databricks-workshop-patient-journey"


def test_a_manual_build_replaces_the_previous_one(repo, tmp_path):
    stale = tmp_path / "manual" / "courseware" / "old-content.zip"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"old")
    out = vocareum.build(release(repo), "manual", tmp_path)
    assert sorted(p.name for p in out.iterdir()) == COURSEWARE_FILES


def test_an_api_build_writes_the_zip_the_deploy_sends(repo, tmp_path):
    out = vocareum.build(release(repo), "api", tmp_path)
    assert out == tmp_path / "api" / "courseware.zip"
    courseware = zipfile.ZipFile(out)
    assert sorted(courseware.namelist()) == [f"courseware/{name}" for name in COURSEWARE_FILES]
    assert courseware.read("courseware/databricks-workshop-patient-journey-content.zip") == release(repo)


def test_an_unknown_upload_is_refused(repo, tmp_path):
    with pytest.raises(vocareum.CoursewareError, match="manual, api"):
        vocareum.build(release(repo), "email", tmp_path)


def test_the_release_strips_the_courseware_and_its_script():
    stripped = makefile_list("MAINTAINER_ONLY")
    for path in ["docs/facilitators", "vocareum", "scripts/vocareum.py", "tests/test_vocareum.py"]:
        assert path in stripped, f"{path} would ship on main"
