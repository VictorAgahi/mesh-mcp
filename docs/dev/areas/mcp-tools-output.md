# Area: mcp-tools-output (tool schemas, rendering, stdio, CLI)

Code: `crates/mesh-server/src/{tools/**,cli/**,main,lib,protocol,framing,hello}.rs`, `crates/mesh-core/src/{docs,health,audit,governance,identity,socket}.rs`.

## Key files (lines)
- `tools/mod.rs` 1264 (`McpTool` trait, truncation), `smart_search.rs` 2276, `analyze_grpc.rs` 1502, `find_dependents.rs` 586, `visualize_mesh.rs` 347, `analyze_impact.rs` 254.
- `cli/doctor.rs` 1693, `cli/stats.rs` 1060, `cli/init.rs` 939, `main.rs` 1075, `framing.rs` 104 (the only stdout writer).
- `mesh-core/src/audit.rs` 1963 (append-only SQLite, chained SHA-256), `health.rs` 1195, `docs.rs` 936.

## Commands
- `make t CRATE=mesh-server TEST=integration_tests`; others: `find_dependents_package`, `http_routes`, `doctor_repairable_health`, `payload_types`, `stdio_resilience`, `config_secrets`.
- `make t CRATE=mesh-core TEST=lib FILTER=audit`. Whole area: `make affected`.
- Mutation (3-5, only for security, output cap and schema rules): `make mutate FILE=crates/mesh-server/src/tools/mod.rs SED='s/48 \* 1024/480 * 1024/' CRATE=mesh-server TEST=integration_tests`.

## Invariants
- stdout only through `StdioFramingActor`; never `println!`, `print!`, `dbg!`; logs via `tracing` to stderr.
- Output cap 48 KB with structured sub-scope truncation guidance; GFM markdown rather than raw JSON.
- Schemas: `schemars::JsonSchema` + `#[serde(deny_unknown_fields)]`, negative constraints ("DO NOT ...") in descriptions.
- Secrets masked as `[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]`; path errors are `-32602` delivered with `isError: true`.
- Guarded repos (`proto-registry`) return an RSAH structured refusal.

## Traps seen here
- A new tool changes tool counts in README, docs/mcp-tools.md, CLAUDE.md, tests that assert `tools/list`: grep before delivering.
- A paging footer must name an offset that advances; a tool must not claim "none" when the search was bounded.
- The session's MCP `smart_search` indexes the MAIN checkout (8.0.1): use `make symbols` for 9.0 code.

## Fixtures
Inline `tempfile` workspaces in `crates/mesh-server/tests/*.rs`; `examples/` for CLI smoke tests.
