"""The skeleton generator (scripts/skeleton.py): each marked exercise in a solution becomes its hint plus its stub."""

import subprocess
from pathlib import Path

import pytest

import pipeline_code as pc
import skeleton
from conftest import ROOT, makefile_list


def test_an_exercise_becomes_its_hint_and_its_uncommented_stub():
    solution = (
        "df = (\n"
        "    read()\n"
        "    # TODO-BEGIN: add the file metadata\n"
        '    .select("*", "_metadata")\n'
        "    # TODO-STUB\n"
        '    # .select("*")\n'
        "    # TODO-END\n"
        ")\n"
    )
    assert skeleton.generate(solution) == (
        "df = (\n"
        "    read()\n"
        "    # TODO: add the file metadata\n"
        '    .select("*")\n'
        ")\n"
    )


@pytest.mark.parametrize(
    "solution",
    [
        "# TODO-BEGIN: hint\nsolve()\n# TODO-STUB\n# stub()\n",  # never closed
        "# TODO-BEGIN: hint\nsolve()\n# TODO-END\n",  # no stub marker
        "# TODO-BEGIN: a\n# TODO-BEGIN: b\n# TODO-STUB\n# TODO-END\n",  # nested
        "solve()\n# TODO-STUB\n",  # stub outside an exercise
        "solve()\n# TODO-END\n",  # end outside an exercise
        "# TODO-BEGIN: hint\nsolve()\n# TODO-STUB\nstub()\n# TODO-END\n",  # stub line not commented out
    ],
    ids=["unclosed", "no-stub", "nested", "stray-stub", "stray-end", "live-stub"],
)
def test_malformed_markers_are_rejected_with_the_line_number(solution):
    with pytest.raises(skeleton.MarkerError, match=r"line \d+"):
        skeleton.generate(solution)


NOTEBOOK_SOLUTION = """\
# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 5: define the pipeline

# COMMAND ----------

spec = {
    "name": name,
    # TODO-BEGIN: run the pipeline on serverless compute
    "serverless": True,
    # TODO-STUB
    # TODO-END
}

# COMMAND ----------

def run():
    # TODO-BEGIN: start an update and wait for it
    return lab.run_pipeline(wait=True)
    # TODO-STUB
    # return None  # replace with your code
    # TODO-END
"""


def test_a_notebook_source_file_keeps_its_cells_and_each_exercise_its_own_indent():
    assert skeleton.generate(NOTEBOOK_SOLUTION) == """\
# Databricks notebook source
# MAGIC %md
# MAGIC ## Step 5: define the pipeline

# COMMAND ----------

spec = {
    "name": name,
    # TODO: run the pipeline on serverless compute
}

# COMMAND ----------

def run():
    # TODO: start an update and wait for it
    return None  # replace with your code
"""


def test_generating_a_skeleton_again_changes_nothing():
    once = skeleton.generate(NOTEBOOK_SOLUTION)
    assert skeleton.generate(once) == once


# The committed skeleton, against the solutions in this repo.


def test_the_committed_skeleton_is_up_to_date_with_the_solutions():
    expected = skeleton.build(ROOT)
    assert expected, "no solution files"
    stale = [p for p, text in expected.items() if not (ROOT / p).is_file() or (ROOT / p).read_text() != text]
    assert stale == [], "out of date with solutions/: run make skeleton"


def test_make_skeleton_writes_each_solution_to_its_lab_path_and_a_second_run_changes_nothing(tmp_path):
    (tmp_path / "solutions/src/pipeline").mkdir(parents=True)
    (tmp_path / "solutions/src/pipeline/a.py").write_text("# TODO-BEGIN: hint\nsolve()\n# TODO-STUB\n# stub()\n# TODO-END\n")
    assert skeleton.write(tmp_path) == [Path("src/pipeline/a.py")]
    assert (tmp_path / "src/pipeline/a.py").read_text() == "# TODO: hint\nstub()\n"
    assert skeleton.write(tmp_path) == []


def test_every_file_the_pipeline_runs_comes_from_a_solution():
    # A renamed or deleted solution must not leave its old skeleton file behind for the pipeline to pick up. Other
    # folders with skeleton files (lab/) also hold files written by hand.
    expected = set(skeleton.build(ROOT))
    folder = pc.PIPELINE_DIR.relative_to(ROOT)
    lab = {p.relative_to(ROOT) for p in pc.PIPELINE_DIR.iterdir() if p.is_file()}
    assert lab - {p for p in expected if p.parent == folder} == set()


@pytest.mark.parametrize("path", [p for p in skeleton.build(ROOT) if p.suffix == ".py"], ids=str)
def test_every_generated_python_file_parses(path):
    pc.parse(ROOT / path)  # raises SyntaxError if a stub isn't valid Python


@pytest.mark.parametrize("solution", pc.pipeline_files(pc.SOLUTIONS_DIR), ids=lambda p: p.name)
def test_each_generated_pipeline_file_still_plans_the_same_tables_as_its_solution(solution):
    # An unfinished skeleton must still run: "Run pipeline" plans every file, and later layers read these tables.
    generated = pc.parse(pc.PIPELINE_DIR / solution.name)  # raises SyntaxError if the stub isn't valid Python
    assert pc.datasets(generated).keys() == pc.datasets(pc.parse(solution)).keys()
    assert pc.top_level_actions(generated) == []


# The release: the solutions and everything that reads them stay on dev.


def test_the_release_strips_the_solutions_and_everything_that_reads_them():
    stripped = makefile_list("MAINTAINER_ONLY")
    for path in ["solutions", "scripts/skeleton.py", "tests/test_skeleton.py", "tests/test_pipeline.py", "tests/test_definitions.py"]:
        assert path in stripped, f"{path} would ship on main"
    assert str(pc.PIPELINE_DIR.relative_to(ROOT)) in makefile_list("RELEASE_REQUIRED")


def test_no_file_that_ships_on_main_contains_an_exercise_marker():
    stripped = makefile_list("MAINTAINER_ONLY")
    tracked = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    shipped = [p for p in tracked if not any(p == s or p.startswith(f"{s}/") for s in stripped)]
    leaked = [p for p in shipped if skeleton.ANY_MARKER.search((ROOT / p).read_text(errors="ignore"))]
    assert leaked == []


def test_only_newlines_end_a_line_and_markers_may_have_trailing_spaces():
    # str.splitlines() would also split on characters such as U+2028 inside a string literal.
    solution = "x = 'a b'\n# TODO-BEGIN: hint  \nsolve()\n# TODO-STUB \n# stub()\n# TODO-END\t\n"
    assert skeleton.generate(solution) == "x = 'a b'\n# TODO: hint\nstub()\n"


# The facilitator guide: each checkpoint shows the exercises' solutions, filled in from solutions/.


def test_each_exercise_gives_its_hint_and_its_solution_lines_dedented():
    assert skeleton.exercises(NOTEBOOK_SOLUTION) == [
        ("run the pipeline on serverless compute", '"serverless": True,'),
        ("start an update and wait for it", "return lab.run_pipeline(wait=True)"),
    ]
    nested = "if x:\n    # TODO-BEGIN: hint\n    a = (\n        1\n    )\n    # TODO-STUB\n    # TODO-END\n"
    assert skeleton.exercises(nested) == [("hint", "a = (\n    1\n)")]
    assert skeleton.exercises("x = 1\n") == []


def guide_repo(tmp_path):
    (tmp_path / "solutions/lab").mkdir(parents=True)
    (tmp_path / "solutions/lab/a.py").write_text(
        "x = 1\n# TODO-BEGIN: set y\ny = 2\n# TODO-STUB\n# y = 0\n# TODO-END\n"
        "    # TODO-BEGIN: set z\n    z = 3\n    # TODO-STUB\n    # TODO-END\n"
    )
    (tmp_path / "solutions/lab/given.py").write_text("x = 1\n")
    return tmp_path


def test_the_guide_gets_each_exercise_of_a_solution_in_its_region_and_nothing_else_changes(tmp_path):
    guide = "# Guide\n\n<!-- solution: solutions/lab/a.py -->\nstale text\n<!-- end solution -->\n\nAfter.\n"
    assert skeleton.fill_guide(guide, guide_repo(tmp_path)) == (
        "# Guide\n\n"
        "<!-- solution: solutions/lab/a.py -->\n"
        "From [`solutions/lab/a.py`](../../solutions/lab/a.py):\n\n"
        "**set y**\n\n```python\ny = 2\n```\n\n"
        "**set z**\n\n```python\nz = 3\n```\n"
        "<!-- end solution -->\n\nAfter.\n"
    )


def test_a_solution_without_exercises_gets_only_its_link_and_filling_again_changes_nothing(tmp_path):
    root = guide_repo(tmp_path)
    once = skeleton.fill_guide("<!-- solution: solutions/lab/given.py -->\n<!-- end solution -->\n", root)
    assert once == (
        "<!-- solution: solutions/lab/given.py -->\n"
        "From [`solutions/lab/given.py`](../../solutions/lab/given.py): nothing to fill in.\n"
        "<!-- end solution -->\n"
    )
    assert skeleton.fill_guide(once, root) == once


@pytest.mark.parametrize(
    "guide",
    [
        "<!-- solution: solutions/lab/missing.py -->\n<!-- end solution -->\n",
        "<!-- solution: solutions/lab/a.py -->\ntext\n",
        "<!-- end solution -->\n",
    ],
    ids=["unknown-path", "unclosed", "stray-end"],
)
def test_a_broken_guide_region_is_rejected_with_the_line_number(tmp_path, guide):
    with pytest.raises(skeleton.GuideError, match=r"line \d+"):
        skeleton.fill_guide(guide, guide_repo(tmp_path))


def test_make_skeleton_also_fills_the_facilitator_guide_and_a_second_run_changes_nothing(tmp_path):
    root = guide_repo(tmp_path)
    (root / skeleton.GUIDE).parent.mkdir(parents=True)
    (root / skeleton.GUIDE).write_text("<!-- solution: solutions/lab/given.py -->\n<!-- end solution -->\n")
    assert skeleton.GUIDE in skeleton.write(root)
    assert "nothing to fill in" in (root / skeleton.GUIDE).read_text()
    assert skeleton.write(root) == []


def test_the_committed_facilitator_guide_is_up_to_date_with_the_solutions():
    guide = (ROOT / skeleton.GUIDE).read_text()
    assert skeleton.fill_guide(guide, ROOT) == guide, "out of date with solutions/: run make skeleton"


def test_every_solution_with_an_exercise_has_a_checkpoint_in_the_facilitator_guide():
    guide = (ROOT / skeleton.GUIDE).read_text()
    named = {m.group(1) for m in map(skeleton.REGION_BEGIN.match, guide.split("\n")) if m}
    with_exercises = {f"{skeleton.SOLUTIONS}/{p}" for p in skeleton.build(ROOT)
                      if skeleton.exercises((ROOT / skeleton.SOLUTIONS / p).read_text())}
    assert with_exercises and with_exercises - named == set()


def test_the_release_strips_the_facilitator_guide():
    assert any(str(skeleton.GUIDE).startswith(f"{s}/") for s in makefile_list("MAINTAINER_ONLY"))
    assert not skeleton.ANY_MARKER.search((ROOT / skeleton.GUIDE).read_text())
