"""Build and upload the Vocareum courseware. Maintainer-only.

    make vocareum-build                the courseware for a manual upload, in build/vocareum/manual/courseware/
    make vocareum-build UPLOAD=api     the courseware ZIP the API upload sends, in build/vocareum/api/
    make vocareum-deploy DRY_RUN=1     show what a deploy would send, without the token
    make vocareum-deploy               upload the courseware and the part settings (needs $VOCAREUM_PAT)

Both build from the newest stable release (RELEASE=<tag> to pick another).

Every delivery uses the same course, assignment and part (vocareum/part.json). The courseware
is config.json, manifest.mf (a fresh GUID on every deploy) and the content ZIP: the files of one release tag,
under the lab folder's name. A tag that holds a maintainer-only path is refused, so dev never ships by mistake.

part.json's session_length is in minutes as far as we know (the part read "300" next to a "3000" budget); #13
reads it back in the UI after the first deploy.
"""

import argparse
import base64
import io
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
COURSEWARE = ROOT / "vocareum"
CONFIG = json.loads((COURSEWARE / "config.json").read_text())
LAB_FOLDER = CONFIG["content"]["folder"]  # the content ZIP's root folder
CONTENT_ZIP = CONFIG["content"]["src"]  # the content ZIP's name in the courseware
API = "https://api.vocareum.com/api/v2"
UPLOADS = ("manual", "api")  # how the courseware reaches Vocareum: through its UI, or through its API
STABLE_TAG = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")


class CoursewareError(Exception):
    """The courseware can't be built or uploaded."""


def latest_stable(tags: list[str]) -> str:
    """The newest release tag without a pre-release suffix, such as v1.2.0 (not v1.3.0-rc.1)."""
    stable = [(tuple(int(x) for x in m.groups()), t) for t in tags if (m := STABLE_TAG.match(t))]
    if not stable:
        raise CoursewareError("There is no stable release tag (vX.Y.Z) yet: release one, or pass RELEASE=<tag>.")
    return max(stable)[1]


def git(repo: Path, *args: str) -> bytes:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True).stdout


def content_zip(repo: Path, tag: str, maintainer_only: list[str]) -> bytes:
    """The lab files committed at `tag`, zipped under LAB_FOLDER/. Refuses a tag that holds a maintainer-only path."""
    files = git(repo, "ls-tree", "-r", "--name-only", "-z", tag).decode().split("\0")
    leaked = sorted({m for m in maintainer_only for f in files if f == m or f.startswith(f"{m}/")})
    if leaked:
        raise CoursewareError(f"{tag} holds maintainer-only paths ({', '.join(leaked)}): it is not a release of main.")
    return git(repo, "archive", "--format=zip", f"--prefix={LAB_FOLDER}/", tag)


def manifest() -> str:
    """manifest.mf with a fresh GUID. Vocareum sets up the workspace again only when the GUID changes."""
    m = json.loads((COURSEWARE / "manifest.mf").read_text())
    m["guid"] = str(uuid.uuid4())
    return json.dumps(m, separators=(",", ":"))


def courseware_files(content: bytes) -> dict[str, bytes]:
    """The files of /voc/private/courseware/: config.json, a fresh manifest.mf and the content ZIP."""
    # content.entry is optional: without it, Vocareum opens the workspace and participants open the lab folder.
    if entry := CONFIG["content"].get("entry"):
        entry = f"{LAB_FOLDER}/{entry}"
        if not any(n.startswith(f"{entry}.") for n in zipfile.ZipFile(io.BytesIO(content)).namelist()):
            raise CoursewareError(f"The content ZIP has no entry notebook {entry} (config.json's content.entry).")
    return {"config.json": (json.dumps(CONFIG, indent=2) + "\n").encode(), "manifest.mf": manifest().encode(), CONTENT_ZIP: content}


def courseware_zip(content: bytes) -> bytes:
    """What the API upload sends to the `private` target: the courseware files under courseware/."""
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in courseware_files(content).items():
            z.writestr(f"courseware/{name}", data)
    return out.getvalue()


def build(content: bytes, upload: str, out_dir: Path) -> Path:
    """Write the courseware for one kind of upload under out_dir, and return where it is.

    manual: manual/courseware/ holds the three files, to upload as they are into /voc/private/courseware/.
    api: api/courseware.zip is the ZIP the deploy sends, with its own fresh manifest GUID (a deploy builds another).
    """
    if upload == "manual":
        target = out_dir / "manual" / "courseware"
        shutil.rmtree(target, ignore_errors=True)
        target.mkdir(parents=True)
        for name, data in courseware_files(content).items():
            (target / name).write_bytes(data)
    elif upload == "api":
        target = out_dir / "api" / "courseware.zip"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(courseware_zip(content))
    else:
        raise CoursewareError(f"Unknown upload {upload!r}: use one of {', '.join(UPLOADS)}.")
    return target


def deploy(content: bytes, send, dry_run: bool = False, log=print) -> None:
    """Merge part.json's settings into the part, then upload the courseware (reset=1 replaces what was there).

    A part PUT needs the whole part, so the settings are merged into a fresh GET of it. `send(method, path, body)`
    returns Vocareum's JSON reply. A dry run builds everything and shows it, but never calls `send`. The two PUTs
    aren't atomic: if the upload fails, the part already has the new settings; deploy again once it's fixed.
    """
    target = json.loads((COURSEWARE / "part.json").read_text())
    path = f"courses/{target['course']}/assignments/{target['assignment']}/parts/{target['part']}"
    courseware = courseware_zip(content)
    upload = {"update": 1, "content": [{"target": "private", "zipcontent": base64.b64encode(courseware).decode(), "reset": 1}]}

    if dry_run:
        log(f"Dry run: nothing is sent. The deploy would, on {API}/{path}:")
        log(f"1. GET the part, then PUT it back with these settings and \"update\": 1:")
        log(json.dumps(target["settings"], indent=2))
        log(f"2. PUT the courseware to target private with reset 1 ({len(courseware):,} bytes zipped):")
        z = zipfile.ZipFile(io.BytesIO(courseware))
        for info in z.infolist():
            log(f"   {info.filename}  ({info.file_size:,} bytes)")
        log("   manifest.mf: " + z.read("courseware/manifest.mf").decode())
        return

    def call(method, body=None):
        reply = send(method, path, body)
        if "error" in reply:
            error = reply["error"]
            raise CoursewareError(f"Vocareum refused {method} {path}: {error.get('message', error) if isinstance(error, dict) else error}")
        return reply

    parts = call("GET").get("parts") or []
    if not parts:
        raise CoursewareError(f"Vocareum returned no part for {path}: check part.json.")
    part = parts[0]
    call("PUT", {**part, **target["settings"], "update": 1})
    log(f"Part settings updated: {target['settings']}")
    reply = call("PUT", upload)
    log(f"Courseware uploaded ({len(courseware):,} bytes): {json.dumps(reply)}")


def vocareum_send(token: str):
    def send(method, path, body=None):
        request = urllib.request.Request(
            f"{API}/{path}", method=method, data=None if body is None else json.dumps(body).encode(),
            # Vocareum's Cloudflare front end rejects urllib's default User-Agent (error code 1010).
            headers={"Authorization": f"Token {token}", "Content-Type": "application/json",
                     "User-Agent": "workshop-courseware-deploy/1.0"})
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:
            return {"error": f"HTTP {e.code}: {e.read().decode(errors='replace')[:500]}"}
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            return {"error": f"{type(e).__name__}: {e}"}
    return send


def release_content(tag: str | None, maintainer_only: list[str]) -> tuple[str, bytes]:
    """Fetch the tags from origin, then zip the given tag or the newest stable one."""
    git(ROOT, "fetch", "--quiet", "--tags", "origin")
    tag = tag or latest_stable(git(ROOT, "tag", "--list", "v*").decode().split())
    return tag, content_zip(ROOT, tag, maintainer_only)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["build", "deploy"])
    parser.add_argument("--upload", choices=UPLOADS, default="manual",
                        help="build: the courseware for a manual upload in the UI (default) or for the API upload")
    parser.add_argument("--tag", help="the release to package (default: the newest stable tag on origin)")
    parser.add_argument("--maintainer-only", default="", help="the Makefile's MAINTAINER_ONLY paths")
    parser.add_argument("--dry-run", action="store_true", help="deploy: show what would be sent, send nothing")
    args = parser.parse_args(argv)
    try:
        token = os.environ.get("VOCAREUM_PAT", "")
        if args.command == "deploy" and not token and not args.dry_run:
            raise CoursewareError("Set VOCAREUM_PAT to your Vocareum personal access token (or pass DRY_RUN=1).")
        tag, content = release_content(args.tag, args.maintainer_only.split())
        if args.command == "build":
            out = build(content, args.upload, ROOT / "build" / "vocareum")
            print(f"Courseware of {tag} for {'a manual' if args.upload == 'manual' else 'the API'} upload: {out.relative_to(ROOT)}")
            if args.upload == "manual":
                print("Upload its three files, as they are, into /voc/private/courseware/ (see vocareum/README.md).")
        else:
            print(f"Deploying the courseware of {tag}")
            deploy(content, send=vocareum_send(token), dry_run=args.dry_run)
    except (CoursewareError, subprocess.CalledProcessError) as e:
        detail = e.stderr.decode(errors="replace").strip() if isinstance(e, subprocess.CalledProcessError) and e.stderr else e
        print(f"error: {detail}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
