"""One-time workspace preparation for the patient journey lab (run by a workspace admin).

    uv run --with databricks-sdk python lab/admin_setup.py --profile <ADMIN_PROFILE> [--catalog patient_journey_workshop]

Creates, or updates in place (safe to re-run):
1. catalog <catalog>: every user gets USE CATALOG + CREATE SCHEMA, so each participant can create
   their own <city>_* schemas (and owns them). Nobody gets access to anyone else's schemas.
2. schema <catalog>.lab_shared (read-only for users):
   - volume sample_data with patients/, conditions/, patients_delta/ (from data/)
   - table indian_cities: the 100 lab names (lab/cities.py)
3. workspace folder /Workspace/Users/<admin>/patient_journey_lab (CAN_READ for users):
   - patient_journey_lab   the notebook participants clone
   - lab_helpers           helpers the lab loads with %run
   - code/                 pipeline SQL + data quality report notebook, copied into each participant's folder
Prints the link to the lab notebook for the participant guide.
"""

from __future__ import annotations

import argparse
import base64
import io
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lab"))
from cities import CITIES  # noqa: E402

LAB_FOLDER_NAME = "patient_journey_lab"
VIEWERS_UC = "account users"   # Unity Catalog principal for everyone
VIEWERS_WS = "users"           # workspace group for everyone


def render_lab_notebook(lab_home: str, catalog: str) -> str:
    src = (ROOT / "lab" / "patient_journey_lab.py").read_text()
    return src.replace("__LAB_HOME__", lab_home).replace("__CATALOG__", catalog)


def cities_sql(catalog: str) -> str:
    rows = ",\n  ".join("('{}', '{}', '{}')".format(s, c.replace("'", "''"), st.replace("'", "''")) for s, c, st in CITIES)
    return (
        f"CREATE OR REPLACE TABLE {catalog}.lab_shared.indian_cities "
        "COMMENT 'Lab names: one per participant (pune, pune_2, ... once all are taken)' AS "
        f"SELECT * FROM VALUES\n  {rows}\nAS t(slug, city, state)"
    )


def code_files() -> list[tuple[str, Path, str]]:
    """(relative path in the lab folder, local file, kind) for everything participants copy."""
    out = [(f"code/transformations/{p.name}", p, "file") for p in sorted((ROOT / "src/pipeline/transformations").glob("*.sql"))]
    out.append(("code/data_quality_report", ROOT / "src/notebooks/data_quality_report.py", "notebook"))
    out.append(("code/dq_report.py", ROOT / "src/notebooks/dq_report.py", "file"))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--profile", required=True)
    ap.add_argument("--catalog", default="patient_journey_workshop")
    ap.add_argument("--warehouse-id", help="SQL warehouse for the cities table (default: first one found)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.workspace import ImportFormat, Language

    w = WorkspaceClient(profile=args.profile)
    me = w.current_user.me().user_name
    cat = args.catalog
    lab_home = f"/Workspace/Users/{me}/{LAB_FOLDER_NAME}"
    say = lambda m: print(f"==> {m}")  # noqa: E731
    do = (lambda *_a, **_k: None) if args.dry_run else (lambda f, *a, **k: f(*a, **k))

    def api(method, path, body=None, query=None):
        return w.api_client.do(method, path, body=body, query=query)

    say(f"admin {me}, catalog {cat}, lab folder {lab_home}{' (dry run)' if args.dry_run else ''}")

    # 1. catalog + grants --------------------------------------------------------------------
    try:
        w.catalogs.get(cat)
        print("    catalog exists")
    except Exception:  # noqa: BLE001
        say(f"create catalog {cat}")
        do(api, "POST", "/api/2.1/unity-catalog/catalogs", body={"name": cat, "comment": "Patient journey lab: one set of <city>_* schemas per participant"})
    say(f"grant {VIEWERS_UC}: USE_CATALOG, CREATE_SCHEMA on {cat}")
    do(api, "PATCH", f"/api/2.1/unity-catalog/permissions/catalog/{cat}",
       body={"changes": [{"principal": VIEWERS_UC, "add": ["USE_CATALOG", "CREATE_SCHEMA"]}]})

    # 2. shared, read-only sample data + city names -------------------------------------------
    say(f"schema {cat}.lab_shared + volume sample_data")
    for method, path, body in [
        ("POST", "/api/2.1/unity-catalog/schemas", {"name": "lab_shared", "catalog_name": cat, "comment": "Shared, read-only lab inputs"}),
        ("POST", "/api/2.1/unity-catalog/volumes", {"catalog_name": cat, "schema_name": "lab_shared", "name": "sample_data", "volume_type": "MANAGED",
                                                    "comment": "Synthea sample files copied by every participant"}),
    ]:
        try:
            do(api, method, path, body=body)
        except Exception as err:  # noqa: BLE001
            if "already exists" not in str(err).lower():
                raise
    vol = f"/Volumes/{cat}/lab_shared/sample_data"
    for sub in ("patients", "conditions", "patients_delta"):
        files = sorted((ROOT / "data" / sub).glob("*.csv.gz"))
        say(f"upload {len(files)} file(s) to {vol}/{sub}")
        do(w.files.create_directory, f"{vol}/{sub}")
        for f in files:
            do(lambda p=f: w.files.upload(f"{vol}/{sub}/{p.name}", io.BytesIO(p.read_bytes()), overwrite=True))

    wh = args.warehouse_id or next(iter(w.warehouses.list())).id
    say(f"table {cat}.lab_shared.indian_cities ({len(CITIES)} rows) on warehouse {wh}")
    if not args.dry_run:
        r = w.statement_execution.execute_statement(warehouse_id=wh, statement=cities_sql(cat), wait_timeout="50s")
        if r.status.state.value != "SUCCEEDED":
            raise SystemExit(f"cities table failed: {r.status}")
    say(f"grant {VIEWERS_UC}: USE_SCHEMA on lab_shared, READ_VOLUME on sample_data, SELECT on indian_cities")
    for kind, name, privs in [
        ("schema", f"{cat}.lab_shared", ["USE_SCHEMA"]),
        ("volume", f"{cat}.lab_shared.sample_data", ["READ_VOLUME"]),
        ("table", f"{cat}.lab_shared.indian_cities", ["SELECT"]),
    ]:
        do(api, "PATCH", f"/api/2.1/unity-catalog/permissions/{kind}/{name}", body={"changes": [{"principal": VIEWERS_UC, "add": privs}]})

    # 3. lab folder ----------------------------------------------------------------------------
    say(f"upload lab notebooks and code to {lab_home}")
    uploads = [
        ("patient_journey_lab", render_lab_notebook(lab_home, cat).encode(), "notebook"),
        ("lab_helpers", (ROOT / "lab" / "lab_helpers.py").read_bytes(), "notebook"),
    ] + [(rel, path.read_bytes(), kind) for rel, path, kind in code_files()]
    for rel, content, kind in uploads:
        target = f"{lab_home}/{rel}"
        do(w.workspace.mkdirs, target.rsplit("/", 1)[0])
        b64 = base64.b64encode(content).decode()
        if kind == "notebook":
            do(w.workspace.import_, path=target, content=b64, format=ImportFormat.SOURCE, language=Language.PYTHON, overwrite=True)
        else:
            do(w.workspace.import_, path=target, content=b64, format=ImportFormat.AUTO, overwrite=True)
        print(f"    {rel}")
    say(f"grant {VIEWERS_WS}: CAN_READ on {lab_home}")
    if not args.dry_run:
        folder_id = w.workspace.get_status(lab_home).object_id
        api("PATCH", f"/api/2.0/permissions/directories/{folder_id}",
            body={"access_control_list": [{"group_name": VIEWERS_WS, "permission_level": "CAN_READ"}]})
        nb_id = w.workspace.get_status(f"{lab_home}/patient_journey_lab").object_id
        host = w.config.host.rstrip("/")
        say("done. Participant guide links:")
        print(f"    lab notebook: {host}/editor/notebooks/{nb_id}")
        print(f"    lab folder:   {host}/browse/folders/{folder_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
