#!/usr/bin/env bash
# One-command install of the patient journey pipeline into a Databricks workspace.
#
#   ./init.sh --profile <PROFILE>                 deploy the bundle, upload the sample data, run the job
#   ./init.sh --profile <PROFILE> --load-delta    later: add the 4-row change batch and rerun (SCD2 history)
#
# Options:
#   --profile NAME        Databricks CLI profile (default: the CLI's own auth resolution)
#   --catalog NAME        Unity Catalog catalog, created if missing (default: clinical_data)
#   --schema-prefix PFX   prefix for the raw/bronze/silver/gold/logs schemas, for shared catalogs (default: none)
#   --target prod|dev     bundle target (default: prod; dev = personal copy with prefixed names)
#   --viewer-group NAME   workspace group given read-only access to the code, report notebook,
#                         pipeline and job (default: users = everyone in the workspace)
#   --no-run              deploy and upload only, do not run the job
#   --dry-run             print the plan and commands without calling Databricks
#   -h, --help            show this help
#
# --catalog, --schema-prefix and --viewer-group are remembered per target, so later runs (and
# plain `databricks bundle ...` commands) reuse them. Remove everything with ./teardown.sh.
set -euo pipefail
cd "$(dirname "$0")"

PROFILE="" CATALOG="" PREFIX="" PREFIX_SET=0 VIEWER="" TARGET="prod" RUN=1 DELTA=0 DRY=0
usage() { sed -n '2,21p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }
need_value() { [ $# -ge 2 ] && [ -n "$2" ] || { echo "Missing value for $1" >&2; usage 1; }; }
while [ $# -gt 0 ]; do
  case "$1" in
    --profile) need_value "$@"; PROFILE="$2"; shift 2 ;;
    --catalog) need_value "$@"; CATALOG="$2"; shift 2 ;;
    --schema-prefix) [ $# -ge 2 ] || need_value "$@"; PREFIX="$2"; PREFIX_SET=1; shift 2 ;;
    --target) need_value "$@"; TARGET="$2"; shift 2 ;;
    --viewer-group) need_value "$@"; VIEWER="$2"; shift 2 ;;
    --no-run) RUN=0; shift ;;
    --load-delta) DELTA=1; shift ;;
    --dry-run) DRY=1; shift ;;
    -h|--help) usage 0 ;;
    *) echo "Unknown option: $1" >&2; usage 1 ;;
  esac
done
case "$TARGET" in prod|dev) ;; *) echo "--target must be prod or dev" >&2; exit 1 ;; esac

STATE_DIR=".databricks/bundle/$TARGET"
OVERRIDES="$STATE_DIR/variable-overrides.json"
INIT_STATE=".databricks/init-state-$TARGET.json"

# Reuse remembered values unless given on the command line.
json_get() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get(sys.argv[2], ""))' "$1" "$2" 2>/dev/null || true; }
if [ -f "$OVERRIDES" ]; then
  [ -n "$CATALOG" ] || CATALOG="$(json_get "$OVERRIDES" catalog)"
  [ "$PREFIX_SET" = 1 ] || PREFIX="$(json_get "$OVERRIDES" schema_prefix)"
  [ -n "$VIEWER" ] || VIEWER="$(json_get "$OVERRIDES" viewer_group)"
fi
CATALOG="${CATALOG:-clinical_data}"
VIEWER="${VIEWER:-users}"
case "$VIEWER" in *[,\"]*) echo "--viewer-group may not contain commas or quotes" >&2; exit 1 ;; esac
case "$CATALOG$PREFIX" in *[!A-Za-z0-9_]*) echo "Catalog and schema prefix may only use letters, digits and _" >&2; exit 1 ;; esac

P=(); [ -n "$PROFILE" ] && P=(--profile "$PROFILE")
VARS=(--var "catalog=$CATALOG" --var "viewer_group=$VIEWER"); [ -n "$PREFIX" ] && VARS+=(--var "schema_prefix=$PREFIX")

say() { printf '\n==> %s\n' "$*"; }
run() { printf '    $ %s\n' "$*"; [ "$DRY" = 1 ] || "$@"; }
db() { run databricks "$@" ${P[@]+"${P[@]}"}; }

say "Plan: target=$TARGET catalog=$CATALOG schema_prefix=${PREFIX:-<none>} viewer_group=$VIEWER profile=${PROFILE:-<CLI default>}$([ "$DRY" = 1 ] && echo ' (dry run)')"

# 1. Preflight ------------------------------------------------------------------------------
[ "$DRY" = 1 ] || command -v databricks >/dev/null || { echo "Databricks CLI not found: https://docs.databricks.com/dev-tools/cli/install.html" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 is required (used to read CLI JSON output)" >&2; exit 1; }
if [ "$DRY" = 0 ]; then
  ME="$(databricks current-user me ${P[@]+"${P[@]}"} -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["userName"])')" \
    || { echo "Not signed in. Run: databricks auth login --host <workspace-url> --profile <PROFILE>" >&2; exit 1; }
  echo "    signed in as $ME ($(databricks --version))"
fi

# 2. Catalog --------------------------------------------------------------------------------
if [ "$DELTA" = 0 ]; then
  say "Catalog $CATALOG"
  if [ "$DRY" = 1 ]; then
    run databricks catalogs get "$CATALOG" ${P[@]+"${P[@]}"}
    echo "    (created with 'databricks catalogs create $CATALOG' if it does not exist)"
  elif databricks catalogs get "$CATALOG" ${P[@]+"${P[@]}"} >/dev/null 2>&1; then
    echo "    exists, using it"
  else
    if db catalogs create "$CATALOG" --comment "Patient journey pipeline (created by init.sh)" >/dev/null; then
      echo "    created"
      mkdir -p .databricks && printf '{"catalog_created_by_init": "%s"}\n' "$CATALOG" > "$INIT_STATE"
    else
      cat >&2 <<EOF
Could not create catalog $CATALOG. Either ask a metastore admin to create it (it may need a
managed storage location), or install into a catalog you can already use, e.g.:
  ./init.sh ${PROFILE:+--profile $PROFILE }--catalog <existing_catalog> --schema-prefix cdp_
EOF
      exit 2
    fi
  fi
fi

# 3. Deploy the bundle ----------------------------------------------------------------------
if [ "$DRY" = 0 ]; then
  mkdir -p "$STATE_DIR"
  python3 -c 'import json,sys; json.dump({"catalog": sys.argv[1], "schema_prefix": sys.argv[2], "viewer_group": sys.argv[3]}, open(sys.argv[4], "w"), indent=2)' \
    "$CATALOG" "$PREFIX" "$VIEWER" "$OVERRIDES"
fi
# Always deploy (a no-op when nothing changed), so --load-delta also runs the current code.
say "Deploy bundle (schemas, landing volume, pipeline, job)"
db bundle deploy -t "$TARGET" "${VARS[@]}"

# 3b. Read-only access for the viewer group ---------------------------------------------------
# Granted by the bundle itself (top-level permissions in databricks.yml), so every deploy keeps it;
# this step shows what the workspace actually has.
say "Read-only access for workspace group '$VIEWER': code + report notebook (CAN_READ), pipeline + job (CAN_VIEW)"
if [ "$DRY" = 1 ]; then
  echo "    (applied by bundle deploy; checked here with databricks permissions get / workspace get-permissions)"
else
  SUMMARY="$(databricks bundle summary -t "$TARGET" "${VARS[@]}" ${P[@]+"${P[@]}"} -o json)"
  read -r JOB_ID PIPELINE_ID ROOT_PATH < <(printf '%s' "$SUMMARY" | python3 -c '
import json, sys
d = json.load(sys.stdin)
r = d["resources"]
print(r["jobs"]["patient_journey_job"]["id"], r["pipelines"]["patient_journey"]["id"], d["workspace"]["root_path"])')
  ROOT_ID="$(databricks workspace get-status "$ROOT_PATH" ${P[@]+"${P[@]}"} -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["object_id"])')"
  level_for() {  # level_for <json>  -> the viewer group's permission levels
    python3 -c '
import json, sys
group = sys.argv[1]
acl = json.load(sys.stdin).get("access_control_list", [])
print(",".join(p["permission_level"] for a in acl if a.get("group_name") == group for p in a.get("all_permissions", [])) or "none")' "$VIEWER"
  }
  SHARE_OK=1
  check() {  # check <label> <expected> <levels>
    printf '    %-28s %s\n' "$1" "$3"
    case ",$3," in *",$2,"*) ;; *) SHARE_OK=0 ;; esac
  }
  check "bundle folder (code)" CAN_READ "$(databricks workspace get-permissions directories "$ROOT_ID" ${P[@]+"${P[@]}"} -o json | level_for)"
  check "pipeline $PIPELINE_ID" CAN_VIEW "$(databricks permissions get pipelines "$PIPELINE_ID" ${P[@]+"${P[@]}"} -o json | level_for)"
  check "job $JOB_ID" CAN_VIEW "$(databricks permissions get jobs "$JOB_ID" ${P[@]+"${P[@]}"} -o json | level_for)"
  [ "$SHARE_OK" = 1 ] || echo "    WARNING: group '$VIEWER' is missing an expected permission above" >&2
fi

# 4. Resolve the landing volume path from the deployed bundle --------------------------------
if [ "$DRY" = 1 ]; then
  LANDING="/Volumes/$CATALOG/${PREFIX}raw/landing"
  echo "    landing volume (predicted for prod): $LANDING"
else
  LANDING="$(databricks bundle summary -t "$TARGET" "${VARS[@]}" ${P[@]+"${P[@]}"} -o json | python3 -c '
import json, sys
r = json.load(sys.stdin)["resources"]
v = r["volumes"]["landing"]
schema = v["schema_name"]
if schema.startswith("${"):
    schema = r["schemas"]["raw"]["name"]
print("/Volumes/" + v["catalog_name"] + "/" + schema + "/" + v["name"])
')"
  echo "    landing volume: $LANDING"
fi

# 5. Upload sample data ---------------------------------------------------------------------
upload_dir() {  # upload_dir <local dir> <volume subfolder>
  local f
  db fs mkdir "dbfs:$LANDING/$2"  # fs cp does not create folders inside a volume
  for f in "$1"/*.csv.gz; do
    db fs cp "$f" "dbfs:$LANDING/$2/$(basename "$f")" --overwrite
  done
}
if [ "$DELTA" = 1 ]; then
  say "Upload the change batch (4 patients who moved) into $LANDING/patients"
  upload_dir data/patients_delta patients
else
  say "Upload sample data to $LANDING (re-running is safe: files already ingested are skipped)"
  upload_dir data/patients patients
  upload_dir data/conditions conditions
fi

# 6. Run the job ----------------------------------------------------------------------------
if [ "$RUN" = 1 ]; then
  say "Run the job: pipeline update, then the data quality report"
  db bundle run -t "$TARGET" "${VARS[@]}" patient_journey_job
fi

say "Done"
cat <<EOF
    Tables:  $CATALOG.${PREFIX}bronze / ${PREFIX}silver / ${PREFIX}gold  (dev target: schemas get a dev_<user>_ prefix)
             SELECT * FROM $CATALOG.${PREFIX}gold.active_conditions_summary ORDER BY patient_count DESC
    Report:  $LANDING/reports/latest.html  (HTML, styled)
             <bundle folder>/reports/data_quality_report_latest  (notebook: the same report as Markdown,
             readable by '$VIEWER' without running anything; refreshed on every job run)
             databricks fs cp dbfs:$LANDING/reports/latest.html . ${PROFILE:+--profile $PROFILE}
EOF
[ "$DELTA" = 1 ] || echo "    Next:    ./init.sh ${PROFILE:+--profile $PROFILE }--load-delta   (adds the SCD2 change batch)"
