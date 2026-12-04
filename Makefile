# Release automation for promoting `dev` to `main`. See CONTRIBUTING.md.
# This Makefile and .version live on `dev` only: run it from the `dev` checkout.
# It operates on the `main` worktree (RELEASE_DIR) through `git -C`.
# Written for GNU Make 3.81 (the macOS default): no .ONESHELL, one shell per line.

SHELL := /bin/bash

INTEGRATION_BRANCH := dev
RELEASE_BRANCH := main

# Paths that exist on `dev` but must not ship on `main`.
MAINTAINER_ONLY := AGENTS.md CLAUDE.md CONTEXT.md docs/architecture.md docs/agents docs/adr docs/facilitators vocareum solutions scripts/skeleton.py scripts/vocareum.py tests/test_skeleton.py tests/test_pipeline.py tests/test_definitions.py tests/test_vocareum.py Makefile .version
# Participant-facing paths that must still exist on `main` after the strip.
RELEASE_REQUIRED := README.md docs/LAB_GUIDE.md lab lab/pipeline/transformations assets/diagrams/workshop-dataflow.png

# The worktree that has `main` checked out. Override with `make <target> RELEASE_DIR=<path>`.
RELEASE_DIR ?= $(shell git worktree list --porcelain | awk '/^worktree /{w=substr($$0,10)} $$0=="branch refs/heads/$(RELEASE_BRANCH)"{print w; exit}')
RGIT = git -C "$(RELEASE_DIR)"

# The committed version on `dev`, which is the one that gets merged.
VERSION := $(shell git show $(INTEGRATION_BRANCH):.version 2>/dev/null)
TAG := v$(VERSION)
RELEASE_MSG := chore(release): promote $(INTEGRATION_BRANCH) to $(RELEASE_BRANCH) ($(TAG))

# Previous release tag reachable from the last `main` commit before this release
# (HEAD^ is the first parent, so this works before and after tagging). Stable
# releases skip pre-release tags, so their notes cover everything since the last stable release.
PREV_TAG = $(shell $(RGIT) describe --tags --abbrev=0 --match 'v*' $(if $(findstring -,$(VERSION)),,--exclude 'v*-*') HEAD^ 2>/dev/null)

# Set to the expected GitHub login to publish without the interactive prompt.
PUBLISH_AS ?=

.PHONY: help test skeleton vocareum-build vocareum-deploy check-version check-release-dir promote verify release-commit notes publish

help:
	@echo "Release targets (run from the $(INTEGRATION_BRANCH) checkout), releasing $(TAG) into $(RELEASE_DIR):"
	@echo "  make promote         merge $(INTEGRATION_BRANCH) into $(RELEASE_BRANCH) without committing, strip maintainer-only paths, verify, test"
	@echo "  make verify          check the strip: maintainer-only paths gone, required paths present"
	@echo "  make release-commit  commit the prepared merge"
	@echo "  make notes           print the release notes (commit titles since the previous tag)"
	@echo "  make publish         confirm the gh account, push $(RELEASE_BRANCH), tag $(TAG), publish the GitHub release"
	@echo "  make test            run the offline test suite in this checkout"
	@echo "  make skeleton        regenerate the lab files from solutions/ (each exercise becomes its hint and stub), and the facilitator guide's solutions"
	@echo "  make vocareum-build  build the Vocareum courseware of the newest stable release on origin (RELEASE=<tag> for another):"
	@echo "                       for a manual upload (default, UPLOAD=manual) or for the API upload (UPLOAD=api)"
	@echo "  make vocareum-deploy upload the Vocareum courseware and part settings (needs VOCAREUM_PAT; DRY_RUN=1 sends nothing)"
	@echo ""
	@echo "Release sequence (see CONTRIBUTING.md):"
	@echo "  0. Bump .version in a commit on $(INTEGRATION_BRANCH); the $(RELEASE_BRANCH) worktree must have no uncommitted changes"
	@echo "  1. make promote                    then review the staged diff (git diff --cached) in the $(RELEASE_BRANCH) worktree"
	@echo "  2. make release-commit"
	@echo "  3. make publish                    (or make publish PUBLISH_AS=<github-login> without a terminal)"
	@echo "  4. make vocareum-build             build the courseware for a manual upload, in build/vocareum/manual/courseware/"
	@echo "  5. Upload those three files into /voc/private/courseware/ in Vocareum (see vocareum/README.md)"
	@echo "     Or through the API instead: make vocareum-deploy DRY_RUN=1, then make vocareum-deploy (needs VOCAREUM_PAT)"
	@echo "  Steps 4-5 package the newest stable release on origin; add RELEASE=<tag> for another, such as a release candidate."

test:
	./scripts/test.sh

skeleton:
	python3 scripts/skeleton.py

# The Vocareum courseware (vocareum/, see vocareum/README.md). The ZIPs go to build/vocareum/.
# UPLOAD=manual (the default) or UPLOAD=api: see vocareum/README.md.
UPLOAD ?= manual
vocareum-build:
	python3 scripts/vocareum.py build --upload $(UPLOAD) $(if $(RELEASE),--tag $(RELEASE)) --maintainer-only "$(MAINTAINER_ONLY)"

vocareum-deploy:
	python3 scripts/vocareum.py deploy $(if $(RELEASE),--tag $(RELEASE)) --maintainer-only "$(MAINTAINER_ONLY)" $(if $(DRY_RUN),--dry-run)

check-version:
	@[[ "$(VERSION)" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$$ ]] || { echo ".version committed on $(INTEGRATION_BRANCH) must hold a Semantic Version such as 1.2.3 or 1.2.0-rc.1, got '$(VERSION)'"; exit 1; }

check-release-dir:
	@[ -n "$(RELEASE_DIR)" ] || { echo "No worktree has $(RELEASE_BRANCH) checked out; pass RELEASE_DIR=<path>."; exit 1; }
	@[ "$$($(RGIT) rev-parse --abbrev-ref HEAD)" = "$(RELEASE_BRANCH)" ] || { echo "$(RELEASE_DIR) is not on $(RELEASE_BRANCH)."; exit 1; }

promote: check-release-dir check-version
	@[ -z "$$($(RGIT) status --porcelain)" ] || { echo "$(RELEASE_DIR) has uncommitted changes."; exit 1; }
	@# Maintainer-only paths changed on dev conflict with their deletion on main (modify/delete);
	@# the strip below resolves those, so only a merge that didn't start at all is fatal here.
	$(RGIT) merge --no-ff --no-commit $(INTEGRATION_BRANCH) || $(RGIT) rev-parse -q --verify MERGE_HEAD >/dev/null
	$(RGIT) rm -rf -q --ignore-unmatch -- $(MAINTAINER_ONLY)
	@conflicts="$$($(RGIT) diff --name-only --diff-filter=U)"; [ -z "$$conflicts" ] || { echo "Unresolved conflicts outside the maintainer-only paths:"; echo "$$conflicts"; echo "Resolve them in $(RELEASE_DIR), then run: make verify && (cd $(RELEASE_DIR) && ./scripts/test.sh)"; exit 1; }
	$(MAKE) verify
	cd "$(RELEASE_DIR)" && ./scripts/test.sh
	@echo "Review the staged diff (git -C $(RELEASE_DIR) diff --cached), then run: make release-commit"

verify: check-release-dir
	@fail=0; cd "$(RELEASE_DIR)"; \
	for p in $(MAINTAINER_ONLY); do [ ! -e "$$p" ] || { echo "still present: $$p"; fail=1; }; done; \
	for p in $(RELEASE_REQUIRED); do [ -e "$$p" ] || { echo "missing: $$p"; fail=1; }; done; \
	exit $$fail
	@echo "Strip verified."

release-commit: check-release-dir check-version verify
	@$(RGIT) rev-parse -q --verify MERGE_HEAD >/dev/null || { echo "No merge in progress in $(RELEASE_DIR); run make promote first."; exit 1; }
	$(RGIT) commit -m "$(RELEASE_MSG)"

notes: check-release-dir
	@prev="$(PREV_TAG)"; \
	if [ -n "$$prev" ]; then range="$$prev..HEAD"; else range="HEAD"; fi; \
	$(RGIT) log --no-merges --format='- %s' $$range

publish: check-release-dir check-version verify
	@! $(RGIT) rev-parse -q --verify "refs/tags/$(TAG)" >/dev/null || { echo "Tag $(TAG) already exists; bump .version on $(INTEGRATION_BRANCH)."; exit 1; }
	@[ "$$($(RGIT) log -1 --format=%s)" = "$(RELEASE_MSG)" ] || { echo "HEAD of $(RELEASE_DIR) is not the $(TAG) release commit; run make release-commit first."; exit 1; }
	@login="$$(cd "$(RELEASE_DIR)" && gh api user --jq .login)" || { echo "gh is not logged in."; exit 1; }; \
	repo="$$(cd "$(RELEASE_DIR)" && gh repo view --json nameWithOwner --jq .nameWithOwner)" || exit 1; \
	echo "Publishing $(TAG) to $$repo as gh account: $$login"; \
	if [ -n "$(PUBLISH_AS)" ]; then \
		[ "$$login" = "$(PUBLISH_AS)" ] || { echo "Active gh account is $$login, expected $(PUBLISH_AS). Aborting."; exit 1; }; \
	else \
		read -r -p "Continue with the publish? [y/N] " answer </dev/tty || answer=; \
		[[ "$$answer" =~ ^[Yy]$$ ]] || { echo "Aborted."; exit 1; }; \
	fi
	$(RGIT) push origin $(RELEASE_BRANCH)
	$(RGIT) tag -a $(TAG) -m "Workshop release $(TAG)"
	$(RGIT) push origin $(TAG)
	$(MAKE) -s notes | (cd "$(RELEASE_DIR)" && gh release create $(TAG) --title "$(TAG)" --notes-file - --verify-tag \
		$(if $(findstring -,$(VERSION)),--prerelease,--latest))
