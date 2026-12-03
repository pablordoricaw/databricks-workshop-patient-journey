import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lab" / "data_quality_report"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "lab"))


def makefile_list(name):
    """A list variable from the Makefile on dev, such as MAINTAINER_ONLY."""
    line = next(l for l in (ROOT / "Makefile").read_text().splitlines() if l.startswith(f"{name} :="))
    return line.split(":=", 1)[1].split()
