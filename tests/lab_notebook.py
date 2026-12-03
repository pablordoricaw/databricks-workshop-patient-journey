"""Runs cells of the lab notebook offline, with the names `%run ./lab_helpers` gives it.

NOTEBOOK is the lab notebook in the lab files (the generated skeleton); SOLUTION is its solution, which exists on
dev only."""

from pathlib import Path

import lab_helpers as lh
from conftest import ROOT

NOTEBOOK = ROOT / "lab" / "patient_journey_lab.py"
SOLUTION = ROOT / "solutions" / NOTEBOOK.relative_to(ROOT)


def cells(path: Path) -> list[str]:
    return path.read_text().split("# COMMAND ----------")


def namespace(lab) -> dict:
    """What a notebook cell sees after %run ./lab_helpers and Step 1: the helpers and `lab`."""
    return {**vars(lh), "lab": lab, "displayHTML": lambda *_: None}


def run_cell(path: Path, calling: str, ns: dict) -> dict:
    """Run the one cell of the notebook that calls `calling` (e.g. "lab.create_pipeline(") in ns; returns ns."""
    found = [c for c in cells(path) if calling in c]
    assert len(found) == 1, f"expected one cell calling {calling} in {path.name}, found {len(found)}"
    exec(compile(found[0], f"{path.name}: the cell calling {calling}", "exec"), ns)
    return ns
