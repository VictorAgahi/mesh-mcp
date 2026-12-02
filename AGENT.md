# AGENT.md — Operating Directives for AI Agents Working on MeshMCP

> **Repository**: `VictorAgahi/causalmesh` (MeshMCP)
> **Applicability**: any AI coding agent (Claude Code, Cursor, Windsurf, Copilot, ...)
> **Authoritative rules**: the 7 Commandments and code style in [`CLAUDE.md`](CLAUDE.md). This
> file adds engineering rules and navigation help; if the two disagree, `CLAUDE.md` wins.

---

## 0. Dogfood MeshMCP for navigation

This project is a code-navigation tool; use it on itself. Before grepping or reading a large
source file (`java.rs`, `go.rs`, `python.rs`, `typescript.rs`, `contracts.rs`, `indexer.rs`, or
anything over ~1,000 lines), prefer the running MeshMCP server's tools: `smart_search` to locate a
symbol, `find_dependents` before changing a shared type, `analyze_impact` / `analyze_grpc` for
cross-service effects, `search_docs` for the docs. Reading a whole large file is the fallback,
not the first move. If the tools are not good enough to navigate this repository, that is a bug
worth reporting.

This repository's own config is `.agents/mesh-mcp.toml`
(`roots = ["../crates/*", "../deploy*", "../docs", "../k8s*"]`). The repository root is not a
root itself, but `smart_search` treats an omitted `scope`, `"."`, `"*"` or the exact workspace
root as "all configured roots". Any other path outside the roots is rejected by the
`ValidatedScope` jail ("Sandbox escape attempt detected"); that is intended behaviour.

Behaviours worth knowing:

- `smart_search`'s `query` matches **declared symbol names** (case-insensitive substring), not
  free text. A keyword like `fn` returns nothing by design; pass `fuzzy: true` for a full-text
  scan of the scope.
- A page stops at about 8 KB of results (`limit` default 20); follow the `offset` given in the
  footer instead of raising `limit`. A single large `include_body: true` result can still hit the
  48 KB cap; then read the exact line range `smart_search` reported.
- The project's `PreToolUse:Read` hook blocks whole-file reads of files over ~300 lines and points
  back at `smart_search`; read with `offset`/`limit` instead.

---

## 1. Engineering rules

1. No mock code, pseudo-code or stubs (`todo!()`, `unimplemented!()`).
2. Every change compiles: `cargo build --workspace`.
3. Clippy is clean: `cargo clippy --workspace --all-targets -- -D warnings`.
4. New behaviour comes with tests: `cargo test --workspace`.
5. No `unwrap()` / `panic!()` in production code (workspace lints deny them); use `?` and
   `thiserror`. Tests may `unwrap`.
6. Numbers in documentation come from a measurement recorded in `docs/quality.md` (date,
   platform, command), or they are not written.

---

## 2. The 7 Commandments

Read them in [`CLAUDE.md`](CLAUDE.md), section 2. They are not repeated here.

---

## 3. Codebase map

```
causalmesh/
├── Cargo.toml                 # workspace manifest, release profile (thin LTO), lints
├── mesh-mcp.toml              # annotated example configuration
├── .agents/                   # this repo's own mesh-mcp.toml and coding-agent skills
├── install.sh                 # prebuilt-binary installer (GitHub releases)
├── scripts/                   # install_pilot.sh, determinism.sh, golden/, bench/, test_git_storm.sh
├── deploy/                    # systemd unit, launchd plist
├── bin/mesh-mcp.js            # npm runner (downloads a release binary)
├── docs/                      # architecture, tools, governance, quality (measurements), benchmarks
└── crates/
    ├── mesh-core/src/         # types, contracts (graph), state (snapshot), security (jail),
    │                          # crawler, vfs, watcher (+ watcher/git.rs), index_cache, audit,
    │                          # governance, properties, docs, yaml_stream, health, socket, rescan,
    │                          # config_watch + reload_kind (daemon config reload), root_guard,
    │                          # routes + test_paths (HTTP route matching, test-file rule), search_cache
    ├── mesh-parsers/src/      # guard (AstGuard), decapitate (LanguageKind), languages/* (incl.
    │                          # js_frameworks/, sfc, ts_config), markdown (formatter, 48 KB),
    │                          # graph + topology (rendering)
    ├── mesh-server/src/       # main (CLI, proxy), lib (JSON-RPC loop), framing, protocol,
    │                          # indexer (WorkspaceIndexer), watcher, tools/ (one file per MCP tool),
    │                          # cli/ (doctor, init, graph, hooks, stats)
    └── mesh-daemon/src/       # main, server (socket / named pipe), host (WorkspaceHost: follows the
                               # config file), idle, sandbox (Linux seccomp)
```

Task-specific guides: [`.agents/skills/README.md`](.agents/skills/README.md).

---

## 4. Verification workflow

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p mesh-server -- doctor
```

If a tool argument changes, update the schema in `docs/mcp-tools.md`
(`test_mcp_tools_md_schema_drift_check` enforces it). A change that can move precision/recall is
checked by `.github/workflows/golden.yml`; a change to indexing order or concurrency by
`scripts/determinism.sh`.

---

## 5. Which MCP tool to use

| Need | Tool | Do not |
| :--- | :--- | :--- |
| Find a function, class, method or HTTP route (`PATCH /events/:id/state`) | `smart_search` | use it for docs or whole files; pass generic keywords expecting a text match (use the symbol name, or `fuzzy: true`) |
| Find who imports or depends on a type, package or contract | `find_dependents` | pass very short generic names (`id`, `err`); use it for RPC callers (use `analyze_grpc`) |
| Trace a gRPC method from `.proto` to handlers and clients (who calls this RPC); check wire-format breaks | `analyze_grpc` | use it for Kafka or other async messaging |
| Impact of changing an RPC, service, topic, event or route handler | `analyze_impact` | expect test coverage (the graph does not link tests); read a zero as "nobody does it" (it means not statically resolved in the indexed roots) |
| Read architecture docs and ADRs | `search_docs` | search source code with it |
| See the service topology | `visualize_mesh` | raise `max_services` to see everything; zoom with `service` |
