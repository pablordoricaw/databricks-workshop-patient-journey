"""Shipped files carry no other customer's name, personal identifiers or workspace hosts."""

import re
import subprocess

from conftest import ROOT

FORBIDDEN = re.compile(
    r"iqvia|stryker|pulkit|ppareek|azuredatabricks\.net|adb-\d{6,}|cloud\.databricks\.com|@databricks\.com|hls_de_workshop",
    re.IGNORECASE,
)


def shipped_text_files():
    files = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True).stdout.split()
    if not files:  # not a git checkout yet: fall back to walking the tree
        files = [str(p.relative_to(ROOT)) for p in ROOT.rglob("*") if p.is_file() and ".git" not in p.parts]
    return [f for f in files if not f.startswith("data/") and f != "tests/test_hygiene.py"]


def test_no_forbidden_identifiers():
    hits = []
    for rel in shipped_text_files():
        path = ROOT / rel
        try:
            text = path.read_text()
        except (UnicodeDecodeError, FileNotFoundError):
            continue
        hits += [f"{rel}: {m.group(0)}" for m in FORBIDDEN.finditer(text)]
    assert not hits, hits


def test_no_hard_coded_suryasai_or_emails_in_code():
    for rel in shipped_text_files():
        if rel.endswith((".py", ".sql", ".yml", ".sh")):
            text = (ROOT / rel).read_text()
            assert "suryasai" not in text.lower(), rel
            assert not re.search(r"[\w.]+@[\w-]+\.(com|net|org)\b", text), rel
