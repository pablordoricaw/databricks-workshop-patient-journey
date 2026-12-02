# Vocareum configuration lives on dev only, as code

Course and assignment configuration for the Vocareum delivery (`config.json`, the `manifest.mf` template, part settings, the custom `lab_end.py` and the facilitator guide) lives in `docs/facilitators/` on `dev`, and the release strips that folder from `main` (`MAINTAINER_ONLY` in the Makefile). Facilitators deploy it with a Makefile target rather than by hand in the Vocareum UI, so every delivery is reproducible and reviewed. Keeping it off `main` means participants, who fork `main`, never see facilitator material.
