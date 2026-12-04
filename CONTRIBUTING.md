# Contributing

If you are taking the workshop, follow the instructions in [README.md](README.md). This document is for people developing or maintaining the workshop.

## Branching Strategy

- `main` contains the participant-ready workshop and is the default branch.
- `dev` is the development integration branch.
- Create feature branches from the latest `dev`.
- Open pull requests against `dev`, not `main`.
- A coordinator agent or human maintainer promotes reviewed releases from `dev` to `main`.

Keep each contribution focused, use [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) for commit messages, and run the validation relevant to your changes before opening a pull request. The offline test suite is `./scripts/test.sh`.

## Promote a Workshop Release

A coordinator agent or human maintainer promotes a reviewed release from `dev` to `main`. The release is a merge commit rather than a fast-forward because `main` must omit maintainer-only material. The steps are codified in the [Makefile](https://github.com/pablordoricaw/databricks-workshop-patient-journey/blob/dev/Makefile); run `make help` for a summary.

> [!IMPORTANT]
> **Run every `make` command from the `dev` checkout, never from `main`.**
> The Makefile and `.version` exist only on the `dev` branch; `main` doesn't have them, so `make` fails there. The targets reach into the worktree that has `main` checked out, which they find with `git worktree list`. Pass `RELEASE_DIR=<path>` to point them somewhere else.

### Release configuration

- **Version:** `.version` holds the Semantic Version to release, without the `v` prefix (for example `1.1.0` or `1.2.0-rc.1`). The tag and the GitHub release title are `v` plus that value. Bump it in a commit on `dev` before promoting; the Makefile reads the committed value, not the working copy.
- **Maintainer-only paths:** `MAINTAINER_ONLY` in the Makefile lists paths that exist on `dev` but are stripped from `main`, including the Makefile and `.version` themselves.
- **Required paths:** `RELEASE_REQUIRED` in the Makefile lists participant-facing paths that must still exist on `main` after the strip.

Update those two lists when the repo layout changes.

### Merge and strip

The `main` worktree must have no uncommitted changes. Then run:

```bash
make promote
```

`make promote` checks `.version` and merges `dev` into `main` without committing. It then removes the `MAINTAINER_ONLY` paths, verifies the strip (`make verify`), and runs the offline test suite (`./scripts/test.sh`) in the `main` worktree. Review the complete staged diff in the `main` worktree (`git diff --cached`) and run any further workshop validation relevant to the promoted changes. When both are satisfactory, create the release commit:

```bash
make release-commit
```

### Push, tag, and publish

Stop here until a human maintainer has reviewed the release commit and explicitly approved the push. Never push `main` automatically.

Preview the release notes, then publish:

```bash
make notes
make publish
```

`make publish` refuses to run unless `HEAD` on `main` is the release commit for the current version and the tag doesn't exist yet. It then shows the repository and the `gh` account that will publish, and asks whether to continue. Anything other than `y` aborts before anything is pushed. Without an interactive terminal, such as when an agent runs it, the prompt can't be answered and the publish aborts. In that case, name the account you expect instead: `make publish PUBLISH_AS=<github-login>` skips the prompt and aborts if the active `gh` account is a different one.

After confirmation it pushes `main`, creates and pushes the annotated tag, and publishes the GitHub release:

- The release title is the tag, for example `v1.1.0`.
- The release notes are the titles of the non-merge commits since the previous release tag, or all commits for the first release. A stable release ignores pre-release tags, so its notes cover everything since the last stable release.
- A version with a pre-release suffix such as `-rc.1` is published with `--prerelease`; any other version is marked `--latest`.

Use a major version when a change breaks the participant experience, a minor version for new workshop content, and a patch version for compatible corrections. Use a pre-release suffix such as `-rc.1` for release candidates:

- `1.0.0`: first stable workshop release.
- `1.1.0`: new exercises, modules, or materially expanded content.
- `1.1.1`: corrections, clarified instructions, broken-link fixes, or other compatible workshop fixes.
- `2.0.0`: changes that substantially alter the workshop flow or invalidate prior setup/materials.
- `1.2.0-rc.1`: optional rehearsal/review release before a major workshop event.

Tag only the release commit on `main`.

### If the merge conflicts

Preserve the participant-ready state on `main`: none of the `MAINTAINER_ONLY` paths may be present, and every `RELEASE_REQUIRED` path must remain. Abort and report any conflict that cannot be resolved safely. Never merge `main` back into `dev`; make fixes on a feature branch based on `dev`, integrate them into `dev`, and promote again.

## Exercises and the Skeleton

The solutions in `solutions/` are the only hand-written copy of the code participants write. The lab files at the same path without the `solutions/` prefix (for example `lab/pipeline/transformations/01_bronze.py`, or the lab notebook `lab/patient_journey_lab.py` with its pipeline and job definitions) are the skeleton, generated from them, with each exercise left as a hint and a stub. Don't edit the skeleton by hand. Edit the solution, then run `make skeleton`. The docstring of [scripts/skeleton.py](https://github.com/pablordoricaw/databricks-workshop-patient-journey/blob/dev/scripts/skeleton.py) explains how to mark an exercise. Like `solutions/`, it exists only on `dev`.

`make skeleton` also fills in the solution under each checkpoint of the facilitator guide (`docs/facilitators/FACILITATOR_GUIDE.md`, on `dev` only), so the guide always shows the current solutions.

The offline tests fail if the committed skeleton or the facilitator guide is out of date, if a solution with an exercise has no checkpoint in the guide, if a generated file doesn't parse or declares different tables than its solution, or if an exercise marker ships on `main`.

A stub must keep the whole pipeline running: later layers read the stubbed tables, so it still has to produce every column the code downstream selects. `lab.check()` compares each table's row count with `EXPECTED_COUNTS` in `lab/lab_helpers.py`, which a test checks against `scripts/expected_counts.py`. If you change the data or a rule that changes a count, update both. Prefer a stub whose row count differs from the solution's, so `lab.check()` can tell that the exercise isn't done yet.

In the lab notebook, a stub in the pipeline or job definition doesn't have to run: `lab.create_pipeline()` and `lab.create_job()` check the definition (`pipeline_problems` and `job_problems` in `lab/lab_helpers.py`) and say what to fix. They check only what the lab relies on, so keep the checks in line with the solution's definitions: `tests/test_definitions.py` runs the solution's cells and checks that they create the pipeline and job the lab expects.

## Vocareum Courseware

The Vocareum delivery's courseware lives in `vocareum/` on `dev` only: `config.json`, the `manifest.mf` template, and `part.json` (the course, assignment and part every delivery uses, and the part's settings). [vocareum/README.md](https://github.com/pablordoricaw/databricks-workshop-patient-journey/blob/dev/vocareum/README.md) has the prerequisites and explains how a deploy works. Build and upload it from the `dev` checkout:

```bash
make vocareum-build                # the courseware for a manual upload, in build/vocareum/manual/courseware/
make vocareum-build UPLOAD=api     # the courseware ZIP the API upload sends, in build/vocareum/api/
make vocareum-deploy DRY_RUN=1     # show what a deploy would send; needs no token
make vocareum-deploy               # upload through the API; needs VOCAREUM_PAT in the environment
```

They all package a release tag, never a branch, so release first. Pass `RELEASE=<tag>` to package another tag, such as a release candidate. Upload the manual build's three files into `/voc/private/courseware/` in Vocareum: so far, that is the upload that works. A deploy updates the part's settings, then uploads the courseware through the API with a fresh manifest GUID, replacing what was there, but Vocareum has left that upload pending without landing it.

## Agent-Assisted Development

Coding agents follow this document like any other contributor, plus the agent-specific instructions in [AGENTS.md](https://github.com/pablordoricaw/databricks-workshop-patient-journey/blob/dev/AGENTS.md) (issue tracker, triage labels, and domain docs). `AGENTS.md`, `CLAUDE.md`, `docs/agents/`, and the domain docs (`CONTEXT.md`, `docs/adr/`) exist only on `dev`, like the other `MAINTAINER_ONLY` paths, including the facilitator material in `docs/facilitators/`, the Vocareum courseware in `vocareum/`, the architecture diagram's source in `docs/architecture.md`, and the solutions in `solutions/`; they are stripped from `main` at release.
