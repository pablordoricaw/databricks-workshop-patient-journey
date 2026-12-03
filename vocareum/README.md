# Vocareum courseware

This folder sets up the Vocareum delivery of the workshop. It exists only on `dev`. The release strips it from
`main` (it's in `MAINTAINER_ONLY` in the [Makefile](../Makefile)), so participants, who fork `main`, never see it.
[ADR 0004](../docs/adr/0004-vocareum-configuration-stays-on-dev.md) records why.

| File          | What it holds                                                                                             |
| ------------- | --------------------------------------------------------------------------------------------------------- |
| `config.json` | The Vocareum lab config: the content ZIP's name, its root folder, the entry notebook, each user's catalog |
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

- **Elevated Vocareum access.** You have it if **Settings** (top right) shows a **Personal Access Token** tab.
- **Access to the course in `part.json`**, as a teacher or admin. The deploy updates an existing part. It doesn't
  create the course, the assignment or the part, so the course must already be a Databricks lab.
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

## Deploy

From the `dev` checkout:

```bash
make vocareum-zip                 # build the content ZIP of the newest stable release, in build/vocareum/
make vocareum-deploy DRY_RUN=1    # show what a deploy would send, and send nothing
make vocareum-deploy              # update the part's settings and upload the courseware
```

Add `RELEASE=<tag>` to any of them to package another tag, for example `make vocareum-deploy RELEASE=v1.1.0-rc.1`.

Do a dry run first. It builds everything a deploy would send and prints the part settings, the files in the
courseware with their sizes, and the manifest.

## How a deploy works

The Makefile targets call [`scripts/vocareum.py`](../scripts/vocareum.py) and pass it the Makefile's
`MAINTAINER_ONLY` list. The script then:

1. **Picks the release.** It fetches the tags from `origin` and takes `RELEASE`, or the newest stable tag if you
   didn't pass one.
2. **Builds the content ZIP** with `git archive` of that tag, under the folder named in `config.json`
   (`content.folder`). That is the folder participants see in their workspace. The script refuses a tag that holds
   any `MAINTAINER_ONLY` path, because that tag isn't a release of `main`, so solutions and facilitator material
   can't ship by mistake. It writes the ZIP to `build/vocareum/`, which Git ignores.
3. **Builds the courseware ZIP:** `courseware/config.json`, `courseware/manifest.mf` and the content ZIP. The
   manifest gets a fresh GUID every time, because Vocareum sets up the workspace again only when the GUID changes.
   The script checks that the content ZIP holds the entry notebook in `config.json` (`content.entry`).
4. **Updates the part's settings.** Vocareum's API replaces the whole part on a PUT, so the script reads the part
   first, merges in `settings` from `part.json`, and writes it back.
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
the offline tests (`./scripts/test.sh`). They check, among other things, that the entry notebook ships in the lab
files and that the release strips this folder and the deploy script. Do a dry run before the first real deploy.

The facilitator guide's "Vocareum delivery" section
([FACILITATOR_GUIDE.md](../docs/facilitators/FACILITATOR_GUIDE.md#vocareum-delivery)) covers what to check in
Vocareum around a delivery.
