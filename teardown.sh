#!/usr/bin/env bash
# Remove everything init.sh deployed for a target: the job, the pipeline and its tables, the
# schemas and the landing volume (including the uploaded files and reports).
#
#   ./teardown.sh --profile <PROFILE> [--target prod|dev] [--yes]
#
# Only resources this bundle created are deleted. The catalog is never dropped; if init.sh
# created it, the command to drop it is printed at the end.
set -euo pipefail
cd "$(dirname "$0")"

PROFILE="" TARGET="prod" YES=0
while [ $# -gt 0 ]; do
  case "$1" in
    --profile) PROFILE="$2"; shift 2 ;;
    --target) TARGET="$2"; shift 2 ;;
    --yes) YES=1; shift ;;
    -h|--help) sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

P=(); [ -n "$PROFILE" ] && P=(--profile "$PROFILE")
A=(); [ "$YES" = 1 ] && A=(--auto-approve)

# variable-overrides.json (written by init.sh) supplies the catalog and schema prefix.
databricks bundle destroy -t "$TARGET" ${P[@]+"${P[@]}"} ${A[@]+"${A[@]}"}

STATE=".databricks/init-state-$TARGET.json"
if [ -f "$STATE" ]; then
  CATALOG="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["catalog_created_by_init"])' "$STATE")"
  echo
  echo "init.sh created catalog $CATALOG. It was left in place. To drop it (and anything else in it):"
  echo "  databricks catalogs delete $CATALOG --force ${PROFILE:+--profile $PROFILE}"
fi
