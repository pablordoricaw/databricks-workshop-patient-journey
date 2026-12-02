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
"""

import re
import sys
from pathlib import Path

BEGIN = re.compile(r"^(\s*)# TODO-BEGIN: (\S.*?)\s*$")
STUB = re.compile(r"^\s*# TODO-STUB\s*$")
END = re.compile(r"^\s*# TODO-END\s*$")
STUB_LINE = re.compile(r"^(\s*)# ?(.*)$")
ANY_MARKER = re.compile(r"TODO-(BEGIN|STUB|END)")


class MarkerError(ValueError):
    """The exercise markers in a solution file are malformed."""


def generate(text: str) -> str:
    """The skeleton of one solution file: every exercise replaced by its hint and its stub."""
    out, state, begin_line = [], None, 0  # state: None (outside), "solution" or "stub"
    lines = text.split("\n")
    if text.endswith("\n"):
        lines.pop()
    for number, line in enumerate(lines, start=1):
        if state is None:
            if begin := BEGIN.match(line):
                state, begin_line = "solution", number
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
    return "\n".join(out) + ("\n" if text.endswith("\n") else "")


SOLUTIONS = "solutions"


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
    """Write the skeleton into the lab files; returns the paths whose content changed."""
    changed = []
    for rel, text in build(root).items():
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
    except MarkerError as e:
        sys.exit(f"skeleton: {e}")
    print("\n".join(f"updated {p}" for p in changed) or "skeleton already up to date")
