# Area: config-reload-cache (config, placeholders, reload, index cache)

Code: `crates/mesh-core/src/{config,config_values,config_watch,reload_kind,index_cache,search_cache,properties,member_consts,yaml_stream,routes,state,types}.rs`.

## Key files (lines)
- `config_values.rs` 1335 (placeholder defaults `${K:default}`, masking), `config.rs` 743, `config_watch.rs`, `reload_kind.rs` (which edit forces which reload).
- `index_cache.rs` 1231: SQLite cache, `SCHEMA_VERSION` (const at line ~157), quota. `properties.rs` 1147, `yaml_stream.rs` 1254, `member_consts.rs` 956.
- `routes.rs` 880, `state.rs` 544 (`MeshSnapshot`, `ArcSwap`), `types.rs` 638.

## Commands
- `make t CRATE=mesh-core TEST=lib FILTER=config` (also `index_cache`, `member_consts`, `properties`, `reload`).
- `make t CRATE=mesh-server TEST=config_secrets` (also `index_cache_quota`, `shared_cache_worktrees`, `broker_keys`). Whole area: `make affected`.
- Mutation (3-5): reload rules and secret masking, e.g. `make mutate FILE=crates/mesh-core/src/member_consts.rs SED='s/!is_credential_shaped/is_credential_shaped/' CRATE=mesh-core TEST=lib FILTER=member_consts`.

## Invariants
- Secrets never reach graph, tool output, cache db / -wal / -shm or audit db: use `member_consts::constant_is_a_name`, `name_is_printable`, `mask_placeholder_defaults`.
- Cache key includes `SCHEMA_VERSION`: bump exactly once per PR that changes extraction output; a record is read back only by the same version.
- Config-driven reload runs on the UTILITY pool and a waiting request must not starve; readers never wait on a lock (`ArcSwap`).
- Paths in config are resolved relative to the config file, then through `ValidatedScope`.

## Traps seen here
- `${K:default}` placeholders: the default must not be read as the value, and never be printed.
- Credential-shaped names (`hunter2-prod`, `Bearer_...`, `postgres://u:pw@`, `?token=`) in tests: BUILD AT RUNTIME (concat), never literals (GitHub push protection).
- Grep CASE-INSENSITIVELY when auditing for leaks, including the cache db files.
- Windows and macOS path handling is only built by the weekly platforms workflow.

## Fixtures
Inline TOML / YAML strings in the unit tests (`tests` modules of each file); `crates/mesh-server/tests/config_secrets.rs`.
