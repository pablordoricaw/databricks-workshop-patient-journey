# Participants write the code, from a skeleton generated from the solutions

Participants write the pipeline code and the pipeline and job definitions themselves, filling in exercises in a skeleton, rather than running finished code. The solutions live in `solutions/` on `dev` and are the only hand-written copy: the skeleton on `main` is generated from them by replacing each marked exercise with its hint and a stub that keeps the unfinished files running, and a test fails if the committed skeleton is out of date, so the two never drift. The release strips `solutions/` from `main` (`MAINTAINER_ONLY`), so the lab files never contain them.

## Consequences

- The repository is public, so anyone who opens `dev` on GitHub can see the solutions. We accept that: they are kept out of the lab files, not secret.
- Participants have no solutions to fall back on. A participant who falls behind catches up at a checkpoint, where the facilitator shows the solution for that part.
- The pipeline and job definitions move out of the helpers into the lab notebook, because participants write them.
