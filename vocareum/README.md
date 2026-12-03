# Vocareum courseware

This folder sets up the Vocareum delivery of the workshop. It exists only on `dev`. The release strips it from
`main` (it's in `MAINTAINER_ONLY` in the [Makefile](../Makefile)), so participants, who fork `main`, never see it.
[ADR 0004](../docs/adr/0004-vocareum-configuration-stays-on-dev.md) records why.

| File          | What it holds                                                                                             |
| ------------- | --------------------------------------------------------------------------------------------------------- |
| `config.json` | The Vocareum lab config: the content ZIP's name, its root folder, each user's catalog                     |
| `manifest.mf` | The manifest template. The deploy fills in a fresh GUID each time                                         |
| `part.json`   | The course, assignment and part every delivery uses, and the part settings the deploy applies             |

## Prerequisites

On your machine:

- **A `dev` checkout.** The Makefile and `scripts/vocareum.py` exist only on `dev`, like this folder.
- **GNU Make, Git and Python 3.10 or later.** The script uses only the standard library.
- **Network access to `origin` on GitHub.** The script fetches the release tags from `origin` before it packages one.

In the repo:

- **A published release tag.** A deploy packages a release tag, never a branch, so release first
  ([CONTRIBUTING.md](../CONTRIBUTING.md#promote-a-workshop-release), "Promote a Workshop Release"). By default it takes the newest stable tag (`vX.Y.Z`) on
  `origin`. To deploy a release candidate or an older release, pass `RELEASE=<tag>`.

In Vocareum:

- **Access to the course in `part.json`**, as a teacher or admin. An upload replaces the courseware of an existing
  part. It doesn't create the course, the assignment or the part, so the course must already be a Databricks lab.

For the API upload, also:

- **Elevated Vocareum access.** You have it if **Settings** (top right) shows a **Personal Access Token** tab.
- **A personal access token (PAT)** created under **Settings** > **Personal Access Token**. The deploy needs only
  the **parts** scope, with GET and PUT. Your PAT is tied to your own access: never commit it or share it.
- **The PAT in `VOCAREUM_PAT`**, in the shell you run `make` from. Don't type the token as a command argument,
  where it lands in your shell history. On macOS, store it once in the keychain (with nothing after `-w`, macOS
  prompts for it), then load it from there:

  ```bash
  security add-generic-password -a "$USER" -s vocareum-pat -U -w
  export VOCAREUM_PAT="$(security find-generic-password -a "$USER" -s vocareum-pat -w)"
  ```

  A dry run needs no token.

## Build and upload

There are two ways to get the courseware into Vocareum. Upload it by hand: so far, that is the one that works. The
API upload is accepted, but Vocareum has left it pending without ever landing the files (see
[The API upload](#the-api-upload)).

From the `dev` checkout:

```bash
make vocareum-build                # the courseware for a manual upload, in build/vocareum/manual/courseware/
make vocareum-build UPLOAD=api     # the courseware ZIP the API upload sends, in build/vocareum/api/
make vocareum-deploy DRY_RUN=1     # show what a deploy would send, and send nothing
make vocareum-deploy               # update the part's settings and upload the courseware through the API
```

Add `RELEASE=<tag>` to any of them to package another tag, for example `make vocareum-deploy RELEASE=v1.1.0-rc.1`.

### The manual upload

1. **Build it:** `make vocareum-build`. It writes the three files of `/voc/private/courseware/` to
   `build/vocareum/manual/courseware/`, replacing the previous build: `config.json`, `manifest.mf` with a fresh GUID,
   and the content ZIP. Don't upload `vocareum/manifest.mf` from the repo: it holds a placeholder, not a GUID.
2. **Upload the three files** into `/voc/private/courseware/`: open the part's **Configure Workspace**, then
   `private/courseware/` in its file browser. Put them in the folder itself, not in a subfolder.
3. **Keep the content ZIP zipped.** Vocareum unzips it into each participant's folder when their lab starts. A
   browser upload from macOS can unzip it on the way; if it does, upload through **VS Code** under **Apps** instead.
   Check that the folder holds exactly the three files.
4. **Check it in a fresh session.** Click **End Lab** if a Student View is open, start a new one, and check that the
   lab folder, `databricks-workshop-patient-journey`, is in the workspace.

A manual upload doesn't apply the settings in `part.json`: check them on the part in Vocareum, or apply them with a
deploy once the API upload works.

### The API upload

`make vocareum-deploy` applies the part settings and uploads the courseware through Vocareum's API. Do a dry run
first. It builds everything a deploy would send and prints the part settings, the files in the courseware with their
sizes, and the manifest. `make vocareum-build UPLOAD=api` writes the courseware ZIP a deploy sends, to inspect it
(a deploy builds its own, with another fresh GUID).

**Known problem:** the upload of a 66 MB courseware, most of it the data under `data/`, was accepted with
`"message": "Started"` and a transaction ID, then stayed `pending` for over an hour without any file landing in
`/voc/private/courseware/`. Until it finishes, Vocareum refuses every other upload to the part with "The previous
corresponding API request is not yet complete". The part settings did apply. The upload runs in the background:
the deploy prints the transaction ID, and `GET /api/v2/transaction/<id>` shows its `state` (`pending`, `success` or
`failed`). The deploy doesn't wait for that yet, so "Courseware uploaded" means only that Vocareum accepted it.

## How a build and a deploy work

The Makefile targets call [`scripts/vocareum.py`](../scripts/vocareum.py) and pass it the Makefile's
`MAINTAINER_ONLY` list. A build does steps 1 to 3; a deploy does all five:

1. **Picks the release.** It fetches the tags from `origin` and takes `RELEASE`, or the newest stable tag if you
   didn't pass one.
2. **Builds the content ZIP** with `git archive` of that tag, under the folder named in `config.json`
   (`content.folder`). That is the folder participants see in their workspace. The script refuses a tag that holds
   any `MAINTAINER_ONLY` path, because that tag isn't a release of `main`, so solutions and facilitator material
   can't ship by mistake.
3. **Builds the courseware:** `config.json`, `manifest.mf` and the content ZIP, under `courseware/` in a ZIP for
   the API upload. A build writes them to `build/vocareum/`, which Git ignores. The manifest gets a fresh GUID
   every time, because Vocareum sets up the workspace again only when the GUID changes.
   If `config.json` sets an entry notebook (`content.entry`), the script checks that the content ZIP holds it. It
   sets none, so Vocareum opens the workspace and participants open their lab folder, as the lab guide's first
   step says. A Markdown file such as the lab guide doesn't work as the entry.
4. **Updates the part's settings** (a deploy only, like step 5). Vocareum's API replaces the whole part on a PUT,
   so the script reads the part first, merges in `settings` from `part.json`, and writes it back.
5. **Uploads the courseware** to the part's `private` target with `reset` set, which replaces the previous
   courseware.

Steps 4 and 5 are separate API calls. If the upload fails, the part already has the new settings, so fix the problem
and deploy again.

## The settings in `part.json`

- `databricks_maxusers`: the most users per workspace. 100 is the usual limit for labs that run pipelines.
- `session_length`: how long a participant's lab session lasts, in minutes as far as we know. Check it in the
  Vocareum UI after a deploy (issue #13).
- `endlab`: must stay `terminate`. Vocareum runs the end-of-lab cleanup only when a session terminates, not when it
  stops.

## Changing the config

Edit the files here on a branch from `dev`, like any other change ([CONTRIBUTING.md](../CONTRIBUTING.md)). Then run
the offline tests (`./scripts/test.sh`). They check, among other things, that an entry notebook, if one is set, ships
in the lab files and that the release strips this folder and the deploy script. Do a dry run before
the first real deploy.

The facilitator guide's "Vocareum delivery" section
([FACILITATOR_GUIDE.md](../docs/facilitators/FACILITATOR_GUIDE.md#vocareum-delivery)) covers what to check in
Vocareum around a delivery.
