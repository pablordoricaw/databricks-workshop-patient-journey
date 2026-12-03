"""Generate the skeleton (the lab files participants get) from the solutions. Maintainer-only.

Run `make skeleton` after changing anything in solutions/. Every file solutions/<path> is written to <path>.
Mark each exercise in a solution file like this:

    # TODO-BEGIN: <hint>
    <solution lines>
    # TODO-STUB
    # <stub lines>
    # TODO-END

- The TODO-BEGIN line holds the hint, which becomes `# TODO: <hint>` in the skeleton, at the same indent.
- The lines up to TODO-STUB are the solution. The generator removes them.
- The lines up to TODO-END are the stub, commented out so the solution still runs. The generator removes one
  `# ` from each. The stub can be empty.

The stub must leave a file the pipeline can still plan and run, so an unfinished skeleton doesn't break "Run
pipeline" or the layers after it. Markers work in any file that uses `#` comments, including notebook source files.

`make skeleton` also fills in the facilitator guide (GUIDE): each region from `<!-- solution: solutions/<path> -->` to
`<!-- end solution -->` gets a link to that file and each of its exercises, the hint then the solution lines.
"""

import os
import re
import sys
import textwrap
from typing import NamedTuple
from pathlib import Path

BEGIN = re.compile(r"^(\s*)# TODO-BEGIN: (\S.*?)\s*$")
STUB = re.compile(r"^\s*# TODO-STUB\s*$")
END = re.compile(r"^\s*# TODO-END\s*$")
STUB_LINE = re.compile(r"^(\s*)# ?(.*)$")
ANY_MARKER = re.compile(r"TODO-(BEGIN|STUB|END)")


class MarkerError(ValueError):
    """The exercise markers in a solution file are malformed."""


class Exercise(NamedTuple):
    """One exercise in a solution file: its hint, and the solution lines that answer it."""
    hint: str
    solution: str


def generate(text: str) -> str:
    """The skeleton of one solution file: every exercise replaced by its hint and its stub."""
    return _skeleton_and_exercises(text)[0]


def exercises(text: str) -> list[Exercise]:
    """Each exercise in one solution file, in order, with its solution lines dedented."""
    return _skeleton_and_exercises(text)[1]


def _skeleton_and_exercises(text: str) -> tuple[str, list[Exercise]]:
    """The skeleton of one solution file, and its exercises."""
    out, found, state, begin_line = [], [], None, 0  # state: None (outside), "solution" or "stub"
    lines = text.split("\n")
    if text.endswith("\n"):
        lines.pop()
    for number, line in enumerate(lines, start=1):
        if state is None:
            if begin := BEGIN.match(line):
                state, begin_line = "solution", number
                found.append((begin.group(2), []))  # (hint, solution lines)
                out.append(f"{begin.group(1)}# TODO: {begin.group(2)}")
            elif ANY_MARKER.search(line):
                raise MarkerError(f"line {number}: marker outside an exercise, or without a hint: {line.strip()}")
            else:
                out.append(line)
        elif state == "solution":
            if STUB.match(line):
                state = "stub"
            elif ANY_MARKER.search(line):
                raise MarkerError(f"line {number}: expected # TODO-STUB before {line.strip()} (exercise opened on line {begin_line})")
            else:
                found[-1][1].append(line)
        elif END.match(line):
            state = None
        elif ANY_MARKER.search(line):
            raise MarkerError(f"line {number}: expected # TODO-END before {line.strip()} (exercise opened on line {begin_line})")
        elif stub := STUB_LINE.match(line):
            out.append(stub.group(1) + stub.group(2))
        elif line.strip():
            raise MarkerError(f"line {number}: stub lines must be commented out so the solution still runs: {line.strip()}")
        else:
            out.append(line)
    if state is not None:
        raise MarkerError(f"line {begin_line}: exercise never closed with # TODO-END")
    skeleton = "\n".join(out) + ("\n" if text.endswith("\n") else "")
    return skeleton, [Exercise(hint, textwrap.dedent("\n".join(lines))) for hint, lines in found]


SOLUTIONS = "solutions"
GUIDE = Path("docs/facilitators/FACILITATOR_GUIDE.md")
REGION_BEGIN = re.compile(r"^<!-- solution: (\S+) -->\s*$")
REGION_END = re.compile(r"^<!-- end solution -->\s*$")


class GuideError(ValueError):
    """A solution region in the facilitator guide is malformed or names no solution file."""


def fill_guide(text: str, root: Path) -> str:
    """The facilitator guide with each `<!-- solution: <path> -->` ... `<!-- end solution -->` region filled in with
    the exercises of that solution file: each hint, then its solution. The text outside the regions is kept."""
    out, region = [], None  # region: (path, line number) while inside one
    for number, line in enumerate(text.split("\n"), start=1):
        if region is None:
            out.append(line)
            if begin := REGION_BEGIN.match(line):
                region = (begin.group(1), number)
                out.extend(_region(root, *region))
            elif REGION_END.match(line):
                raise GuideError(f"line {number}: <!-- end solution --> outside a solution region")
        elif REGION_END.match(line):
            out.append(line)
            region = None
        elif REGION_BEGIN.match(line):
            raise GuideError(f"line {number}: expected <!-- end solution --> (region opened on line {region[1]})")
    if region is not None:
        raise GuideError(f"line {region[1]}: solution region never closed with <!-- end solution -->")
    return "\n".join(out)


def _region(root: Path, path: str, number: int) -> list[str]:
    """The lines of one solution region: a link to the solution file, then each exercise's hint and solution."""
    source = root / path
    if not (path.startswith(f"{SOLUTIONS}/") and source.is_file()):
        raise GuideError(f"line {number}: no solution file {path}")
    link = f"From [`{path}`]({os.path.relpath(path, GUIDE.parent)})"
    found = exercises(source.read_text(encoding="utf-8"))
    if not found:
        return [f"{link}: nothing to fill in."]
    lines = [f"{link}:"]
    for hint, solution in found:
        lines += ["", f"**{hint}**", "", "```python", solution, "```"]
    return lines


def build(root: Path) -> dict[Path, str]:
    """The skeleton for every file in solutions/: {path in the lab files: its text}. solutions/<p> becomes <p>."""
    base = root / SOLUTIONS
    files = sorted(p for p in base.rglob("*") if p.is_file() and "__pycache__" not in p.parts)
    out = {}
    for path in files:
        try:
            out[path.relative_to(base)] = generate(path.read_text(encoding="utf-8"))
        except MarkerError as e:
            raise MarkerError(f"{path.relative_to(root)}, {e}") from None
    return out


def write(root: Path) -> list[Path]:
    """Write the skeleton into the lab files and fill in the facilitator guide (if there is one); returns the paths
    whose content changed."""
    changed = []
    outputs = build(root)
    if (root / GUIDE).is_file():
        outputs[GUIDE] = fill_guide((root / GUIDE).read_text(encoding="utf-8"), root)
    for rel, text in outputs.items():
        target = root / rel
        if not target.is_file() or target.read_text(encoding="utf-8") != text:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
            changed.append(rel)
    return changed


if __name__ == "__main__":
    root = Path(__file__).resolve().parent.parent
    try:
        changed = write(root)
    except (MarkerError, GuideError) as e:
        sys.exit(f"skeleton: {e}")
    print("\n".join(f"updated {p}" for p in changed) or "skeleton already up to date")
