# Changelog

## 1.0.0 - 2026-12-06

First public release of MeshMCP, a local MCP server that builds a verifiable map of a polyglot
workspace (event and job flows, gRPC contracts, routes, dependencies) that a person, a CI job or an
agent can query and diff. Every row carries a `path:line` to check.

### What 1.0.0 contains

- **Ten MCP tools**: `smart_search`, `find_dependents`, `analyze_grpc`, `analyze_impact`,
  `search_docs`, `visualize_mesh`, `diff_mesh`, `trace_flow`, `event_anomalies`, `export_asyncapi`
  ([docs/mcp-tools.md](docs/mcp-tools.md)).
- **Languages**, by tier ([docs/parser-support.md](docs/parser-support.md)): priority JavaScript,
  TypeScript (and TSX), Python, Go, Java, Rust, C#; best effort Kotlin, Scala, C++, Ruby, PHP,
  Swift; formats Protobuf and YAML (OpenAPI, AsyncAPI, Spring properties), plus Markdown for
  `search_docs`. Call facts for `trace_flow` exist for TypeScript / JavaScript, Python, Go and Java
  (partial: calls recorded only through declared types, injected fields, imports and the enclosing
  class; calls on locals and parameters are dropped); none for the others.
- **Shared daemon**: `mesh-mcp run` is a stdio proxy to one `meshd` per Git repository, shared by
  worktrees and editor windows, started on demand, exiting after 30 idle minutes; `--standalone`
  keeps everything in one process. The daemon applies a changed `mesh-mcp.toml` without a restart.
  Persistent parse cache per repository, with a size quota.
- **Setup and coverage**: `mesh-mcp init --auto` generates the configuration and, with
  `--write-ide-config`, the MCP entries and a managed routing section in `CLAUDE.md` / `AGENTS.md`;
  `mesh-mcp agent-guide` prints the setup guide for an agent; `mesh-mcp coverage` lists the
  publish/consume-like sites of the source that the graph did not bind, per root, as `path:line`;
  `mesh-mcp doctor`, `graph`, `stats` and `install-hooks` complete the CLI.
- **Safety**: path jail, no network client in the runtime binaries (seccomp network sandbox for
  `meshd` on Linux), secret masking, hash-chained local audit log, optional stop rules.

### Known limits

- No type inference and no HTTP-client-to-route linking.
- Runtime registries, in-house dispatch, topic names built at runtime and C# call chains are not
  resolved; they come back as "not statically resolved", never as a fact.
- Zero-configuration extraction finds about half of the sites on public repositories; a codebase's
  own idioms need configuration ([SETUP.md](SETUP.md)).
- Kotlin, Scala, C++, Ruby, PHP and Swift are kept as they are, with no further investment.

### Measured results

Method, scoring rules and limits: [docs/quality.md](docs/quality.md).

- Agent benchmark on three unseen systems (PostHog, Twenty, Squidex; 81 runs): with MeshMCP
  installed, the agent called it in 0 of 27 runs; forced use did not make the agent faster, cheaper or more complete overall (table in
  [docs/quality.md](docs/quality.md), section 2). MeshMCP does not make an agent faster, cheaper or
  more complete on questions that name the job.
- Out of sample: immich 0 of 6, paperless-ngx 0 of 6, baserow 0 of 5 (blind configuration) and
  1 of 5 (zero configuration).
- Event extraction, default configuration, 30 public repositories: 541 of 1016 sites (53 %);
  43 % on held-out repositories.
- gRPC golden: 27 hand-written edges in online-boutique and otel-demo, precision 1.0, recall 1.0
  (bank-of-anthos has none; it checks that none is invented).
- kubernetes (30,526 files): cold ready in 8 to 17 s, daemon RSS 350 to 380 MB, incremental reload
  median 106 ms.

### Versioning

Version numbers restart at 1.0.0. Earlier releases (up to 8.0.1) and their tags were removed; if you
installed 8.x, reinstall with install.sh, which takes the latest release.
