---
name: mesh-dev-loop
description: Fast edit-build-test loop for MeshMCP in the dev profile (make check, make t, make affected, make lint, make fmt, make symbols). Use whenever you change Rust code or tests in this repo, before reaching for cargo test --release.
---

# mesh-dev-loop

Measured on 8 cores: `cargo test --release -p mesh-parsers --no-run` = 231 s cold, 182 s after a one-line edit.
The same in the dev profile = 35 s cold, 4-8 s after a one-line edit. Never use `--release` in the loop.

## The loop
1. Once per worktree: `make warm` (APFS clone of a warm target dir; seeds `~/cargo-targets/<worktree>`).
2. Before reading a file over 300 lines: `make symbols Q=<symbol>` (our own `smart_search`, decapitated bodies, original line numbers). If it finds nothing (Rust files with a line over 1 KB are not indexed), use `rg -n` then `Read` with offset/limit.
3. After an edit: `make check` (seconds; changed crates plus their dependents).
4. Targeted test: `make t CRATE=mesh-parsers TEST=java_typed_producers FILTER=<name>` (`TEST=lib` or empty = unit tests, `TEST=all` = every binary of the crate).
5. Everything your diff touches: `make affected` (maps changed files to areas in `scripts/dev/areas.json`, runs only those tests).
6. Before every push: `make fmt` (CI fails on formatting), then `make lint` (clippy -D warnings, changed crates).

## Rules
- The full suite is CI's job: `gh pr checks <n>`. Do not loop `cargo test --workspace` locally.
- Extraction or shared-engine change: `make verify TARGET=<name> EXPECT=<sha12 of base>` once, at the end (release build, golden scorer twice).
- One `CARGO_TARGET_DIR` per worktree (default `~/cargo-targets/<worktree dir>`); never share it. Delete it when the ticket is done.
- The shell `cd` is broken in agent shells: absolute paths, `git -C`, `make -C <worktree>`.
- Area playbook before you start: `docs/dev/areas/<area>.md` (the plan printed by `make affected` names it).
- `make help` lists every target. Mutation checks: skill `mesh-mutation-check`.

## Windows and macOS
PR CI is Linux only. `cfg(target_os)` code is built by the weekly platforms workflow, not per PR: if you touch it, say so in the report.
