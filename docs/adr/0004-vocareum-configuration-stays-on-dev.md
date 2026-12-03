# Vocareum configuration lives on dev only, as code

Course and assignment configuration for the Vocareum delivery (`config.json`, the `manifest.mf` template, part settings and the custom `lab_end.py`) lives in `vocareum/` on `dev`, next to the facilitator guide in `docs/facilitators/`, and the release strips both folders from `main` (`MAINTAINER_ONLY` in the Makefile). Facilitators deploy it with a Makefile target rather than by hand in the Vocareum UI, so every delivery is reproducible and reviewed. Keeping it off `main` means participants, who fork `main`, never see facilitator material.
