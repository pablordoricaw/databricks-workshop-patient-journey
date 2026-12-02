#!/usr/bin/env bash
# Offline test suite: no workspace or network access needed beyond installing pytest + pyyaml.
set -euo pipefail
cd "$(dirname "$0")/.."
INDEX="${PIP_INDEX_URL:-https://pypi.org/simple}"
exec uv run --no-project --index-url "$INDEX" --with pytest --with pyyaml -- python -m pytest -q tests "$@"
