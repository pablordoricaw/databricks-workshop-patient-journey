"""Reads pipeline files without running them (no Spark offline): what they declare.

PIPELINE_DIR is the pipeline code in the lab files (the generated skeleton); SOLUTIONS_DIR is its solution, which
exists on dev only."""

import ast
from pathlib import Path

from conftest import ROOT

PIPELINE_DIR = ROOT / "lab" / "pipeline" / "transformations"
SOLUTIONS_DIR = ROOT / "solutions" / PIPELINE_DIR.relative_to(ROOT)


def pipeline_files(folder: Path = PIPELINE_DIR) -> list[Path]:
    return sorted(folder.glob("*.py"))


def parse(path: Path) -> ast.Module:
    return ast.parse(path.read_text(), filename=str(path))


def _dotted(node) -> str:
    """`spark.conf.get` for the call's function, or '' if it isn't a plain dotted name."""
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return ".".join(reversed(parts))
    return ""


def conf_keys(tree: ast.Module) -> set[str]:
    """Every pipeline configuration key read with spark.conf.get("<key>")."""
    return {
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and _dotted(node.func) == "spark.conf.get"
        and node.args and isinstance(node.args[0], ast.Constant)
    }


EXPECTATION_ACTIONS = {"expect": "warn", "expect_or_drop": "drop"}
TOP_LEVEL_CALLS = {"dp.create_streaming_table", "dp.create_auto_cdc_flow"}


def _short_name(node) -> str:
    """The table part of a dataset name: "s.t", f"{SCHEMA}.t" or "t" -> "t"."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value.split(".")[-1]
    if isinstance(node, ast.JoinedStr) and isinstance(node.values[-1], ast.Constant):
        return node.values[-1].value.split(".")[-1]
    raise ValueError(f"dataset name is not a string: {ast.unparse(node)}")


def _kwargs(call: ast.Call) -> dict:
    return {k.arg: k.value for k in call.keywords}


def datasets(tree: ast.Module) -> dict:
    """What a pipeline file declares: {table: {"kind": ..., "expectations": {name: action}, ...}}.

    kind is "streaming_table" (@dp.table or dp.create_streaming_table) or "materialized_view". An AUTO CDC
    flow adds "auto_cdc" to its target: source table, keys, sequencing column, the columns it leaves out and SCD type."""
    found = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            kind, name, expectations = None, node.name, {}
            for dec in node.decorator_list:
                call = dec if isinstance(dec, ast.Call) else None
                func = _dotted(call.func if call else dec)
                if func in ("dp.table", "dp.materialized_view"):
                    kind = "streaming_table" if func == "dp.table" else "materialized_view"
                    if call and "name" in _kwargs(call):
                        name = _short_name(_kwargs(call)["name"])
                elif func.removeprefix("dp.") in EXPECTATION_ACTIONS and call:
                    expectations[call.args[0].value] = EXPECTATION_ACTIONS[func.removeprefix("dp.")]
            if kind:
                found[name] = {"kind": kind, "expectations": expectations}
        elif isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
            func, kw = _dotted(node.value.func), _kwargs(node.value)
            if func == "dp.create_streaming_table":
                found[_short_name(kw["name"])] = {"kind": "streaming_table", "expectations": {}}
            elif func == "dp.create_auto_cdc_flow":
                found[_short_name(kw["target"])]["auto_cdc"] = {
                    "source": _short_name(kw["source"]),
                    "keys": [ast.literal_eval(k) for k in kw["keys"].elts],
                    "sequence_by": ast.literal_eval(kw["sequence_by"]),
                    "except_columns": ast.literal_eval(kw["except_column_list"]) if "except_column_list" in kw else [],
                    "scd_type": int(ast.literal_eval(kw["stored_as_scd_type"])),
                }
    return found


def declared_columns(tree: ast.Module) -> dict:
    """The column names of each table declared with an explicit schema= string: {table: [column, ...]}."""
    found = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or _dotted(node.func) not in ("dp.table", "dp.create_streaming_table"):
            continue
        kw = _kwargs(node)
        if "schema" in kw and "name" in kw:
            schema = ast.literal_eval(kw["schema"])
            found[_short_name(kw["name"])] = [c.split()[0] for c in schema.split(",") if c.strip()]
    return found


def top_level_actions(tree: ast.Module) -> list[str]:
    """Statements that would do something each time the pipeline plans the file, beyond declaring datasets.

    Allowed: the docstring, imports, assignments (e.g. reading the configuration), function definitions and the
    dp.create_* declarations."""
    bad = []
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom, ast.FunctionDef, ast.Assign, ast.AnnAssign)):
            continue
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue  # docstring or comment string
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) and _dotted(node.value.func) in TOP_LEVEL_CALLS:
            continue
        bad.append(ast.unparse(node).splitlines()[0])
    return bad
