---
name: mesh-ticket-worker
description: How a MeshMCP 9.0 ticket worker operates end to end: worktree and branch naming, make targets, SCHEMA_VERSION rule, changelog.d fragment, secrets canaries, report format, token cap.
---

# mesh-ticket-worker

Read first: `docs/dev/review-checklist.md` (defect classes) and the area playbook `docs/dev/areas/<area>.md`. Roles and retro: `docs/dev/harness.md`.

## Setup
- Repo `VictorAgahi/mesh-mcp` (`gh -R VictorAgahi/mesh-mcp`). Worktree `~/Developer/causalmesh-wt/p9-NN`, branch `p9/NN-slug`, from `p9/base`.
- `CARGO_TARGET_DIR=~/cargo-targets/p9-NN`, never shared: `make -C <wt> warm` seeds it. Delete it when done.
- Never touch the main checkout `~/Developer/causalmesh` (uncommitted user config). `cd` is broken in agent shells: absolute paths, `git -C`, `make -C`.
- Never touch the user's meshd: `run --standalone`, isolated `HOME` and `MESH_AUDIT_DB` before launching anything.

## Work
- Commit small, `git push` after each finished item (a rate limit kills a session; unpushed work is lost). `make fmt` before every push.
- Loop and commands: skill `mesh-dev-loop`. Mutation: skill `mesh-mutation-check` (3-5 mutants, report the count).
- PR into `p9/base`, fragment `changelog.d/NN-slug.md` (one short paragraph), NO version bump. Do not merge, tag, or run `claude -p`.
- `SCHEMA_VERSION` (`crates/mesh-core/src/index_cache.rs`): bump once if extraction output changes; if another PR merged first, merge p9/base and re-bump.
- Tests: expected values as literals, a negative decoy per rule, hand-written fixtures. Secrets and canaries are BUILT AT RUNTIME (concat), never key-shaped literals (push protection rejects `sk_live_` style strings).
- No emoji, no unwrap outside tests, no stdout writes, clippy clean.
- CI: `gh pr checks <n>` (Linux only). If a PR shows no checks after retarget, close and reopen it.

## Report (summary only)
PR number + head sha; what was built; measured numbers; deviations; known limits; what you did NOT verify; mutants applied/killed;
temp files and processes cleaned. Stop and report at about 250k tokens, with what is pushed and what is left.
