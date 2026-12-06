# Developer loop for agents and humans. Every target runs in the DEV profile (never --release) unless it says so.
# CI (Linux, .github/workflows/ci.yml) runs the full suite; these targets run only what a change touches.
# CARGO_TARGET_DIR defaults to $MESH_DEV_DIR/<worktree dir name> (MESH_DEV_DIR defaults to ~/.cache/mesh-mcp-dev) (set by scripts/dev/lib.sh); BASE defaults to origin/p9/base.
SHELL := /bin/bash
D := scripts/dev

.PHONY: help check t affected lint fmt mutate verify warm symbols tools-refresh ci-local
help: ## list the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed -E 's/^([a-z-]+):.*## /\1\t/' | awk -F'\t' '{printf "  make %-14s %s\n", $$1, $$2}'

check: ## cargo check --all-targets on the crates changed vs BASE (and their dependents): seconds
	@$(D)/check.sh

t: ## ONE test binary or --lib, dev profile: make t CRATE=mesh-parsers TEST=java_typed_producers FILTER=name (TEST=lib or empty = --lib)
	@test -n "$(CRATE)" || { echo "usage: make t CRATE=mesh-parsers [TEST=<binary>|lib|all] [FILTER=<name>]"; exit 2; }
	@$(D)/t.sh "$(CRATE)" "$(TEST)" "$(FILTER)"

affected: ## changed files vs BASE -> areas.json -> run only those tests (the full suite is CI's job)
	@$(D)/affected.sh

lint: ## clippy -D warnings on the changed crates only
	@$(D)/lint.sh

fmt: ## cargo fmt --all (CI fails on formatting: run before every push)
	@cargo fmt --all

mutate: ## one mutation: make mutate FILE=... SED='s/a/b/' CRATE=... TEST=... FILTER=... -> KILLED or SURVIVED, file always restored
	@test -n "$(FILE)" && test -n "$(SED)" && test -n "$(CRATE)" || { echo "usage: make mutate FILE=path SED='s/a/b/' CRATE=mesh-core [TEST=<binary>|lib] [FILTER=name]"; exit 2; }
	@$(D)/mutate.sh "$$FILE" "$$SED" "$$CRATE" "$$TEST" "$$FILTER"  # via the environment: a $ or backtick in SED must reach sed untouched

verify: ## release build + golden scorer twice: make verify TARGET=p9-NN [WT=path] [EXPECT=<sha12 of the base run>]
	@WT="$(WT)" TARGET="$(TARGET)" EXPECT="$(EXPECT)" $(D)/verify.sh

warm: ## seed CARGO_TARGET_DIR from the warm baseline (APFS clone); REFRESH=1 rebuilds the baseline
	@REFRESH="$(REFRESH)" $(D)/warm.sh

symbols: ## look a symbol up with our own smart_search: make symbols Q=name [SCOPE=path]
	@test -n "$(Q)" || { echo "usage: make symbols Q=<symbol> [SCOPE=<path>]"; exit 2; }
	@python3 -I $(D)/smart_search.py "$(Q)" $(if $(SCOPE),--scope "$(SCOPE)")

tools-refresh: ## rebuild the stable mesh-mcp used by make symbols (run on a fresh p9/base)
	@$(D)/tools-refresh.sh

ci-local: ## what the Linux PR CI runs (fmt, clippy, tests, release, determinism, doctor): slow, rarely needed
	@$(D)/ci-local.sh
