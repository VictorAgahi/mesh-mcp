# Area: indexer-crawler-watcher (walk, index, rescan, daemon)

Code: `crates/mesh-server/src/{indexer,watcher,git,spawn_lock}.rs`, `crates/mesh-core/src/{crawler,watcher,rescan,root_guard,security,paths,vfs}.rs`, `crates/mesh-core/src/watcher/**`, `crates/mesh-daemon/src/**`.

## Key files (lines)
- `mesh-server/src/indexer.rs` 4697: per-file indexing, pool, parse retry, cache hand-off. Read with offset/limit or `make symbols Q=<fn>`.
- `mesh-core/src/crawler.rs` 1298 (walk, depth, excludes), `watcher.rs` 1299 + `watcher/git.rs` 965 (events, git state), `rescan.rs` 214 (pools, priority).
- `mesh-daemon/src/{server,host}.rs` 1283 / 1282 (one meshd per workspace, sessions), `views.rs` 768.

## Commands
- `make t CRATE=mesh-server TEST=determinism`, `... TEST=shared_cache_worktrees`, `... TEST=stdio_resilience`.
- `make t CRATE=mesh-core TEST=lib FILTER=crawler` (also `watcher`, `root_guard`). Daemon: `make t CRATE=mesh-daemon TEST=all`.
- Whole area: `make affected`. Release determinism and the 8x concurrent run are CI's job (`scripts/determinism.sh`).
- Mutation (3-5): `make mutate FILE=crates/mesh-core/src/crawler.rs SED='s/follow_links\(false\)/follow_links(true)/' CRATE=mesh-core TEST=lib FILTER=crawler`.

## Invariants
- `follow_links(false)` on every walk; `ValidatedScope::resolve()` for every path; traversal or symlink escape is `-32602`.
- Rescan pools: watcher rescans at `QOS_CLASS_BACKGROUND` / `nice(10)`, config reload at UTILITY / `nice(5)`.
- Indexing outcome must not depend on CPU contention (hang-guard timeout, not a performance budget); idempotent fingerprint.
- Zero dynamic allocation in the hot loop: `CompactString`, `RepoId = u16`, `ArcSwap<MeshSnapshot>`.

## Traps seen here
- A bound (depth, per-file cap, time budget) must be counted and reported, never shown as a clean result.
- `cfg(target_os)` code (QoS, nice, Windows paths) is not built per PR any more: the weekly platforms workflow looks at it.
- Never touch the user's meshd (`~/.cache/mesh/meshd.sock`): `run --standalone`, isolated HOME and `MESH_AUDIT_DB` BEFORE launching.
- Shared target dirs between worktrees corrupt incremental builds: one `CARGO_TARGET_DIR` per worktree (`make warm`).

## Fixtures
`crates/mesh-server/tests/fixtures/determinism/`, `examples/` (used by `scripts/determinism.sh`), `tempfile` dirs in tests.
