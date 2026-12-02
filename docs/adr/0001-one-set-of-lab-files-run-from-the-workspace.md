# One set of lab files, run from inside the workspace

The workshop has two deliveries (Vocareum, and a fork opened as a Git folder), and both use exactly the same lab files from `main`. Participants do everything from notebooks in their lab folder: a helpers notebook loaded with `%run` creates their schemas, volume, pipeline and job through the API as the participant, and the pipeline runs the SQL in the lab folder where it is. One set of files avoids two labs drifting apart, and notebooks are the only setup that works in both deliveries: Vocareum's course configuration cannot create pipelines or jobs, and participants have a browser, not a CLI.

## Considered options

- **Separate lab files per delivery** (e.g. patched when the content ZIP is built): simpler notebooks, but two labs to keep in step.
- **Keep the Declarative Automation Bundle path** (`init.sh`, `databricks.yml`, `resources/`, `teardown.sh`) for participants with the CLI: removed so there is one way to run the lab. Bring it back as a separate decision if a delivery needs it.
- **A shared admin-prepared workspace** (`lab/admin_setup.py`, a shared catalog, a read-only lab folder each participant cloned from): replaced, because Vocareum provisions each workspace and catalog itself and fork participants have no admin to prepare anything.
