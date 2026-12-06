# MeshMCP

[![License: MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%2FApache--2.0-green.svg)](LICENSE-APACHE)

MeshMCP is a local [Model Context Protocol](https://modelcontextprotocol.io) server, written in
Rust, that builds a verifiable map of a polyglot workspace: event and job flows (producers,
consumers, topics, queues), gRPC contracts, HTTP routes and package dependencies. A person, a CI
job or an agent can query the map and diff it between two Git states. Every row carries a
`path:line` to open and check. It runs on the developer's machine, reads only the directories it
is configured with, and its runtime binaries (`mesh-mcp`, `meshd`) contain no network client
code; only the installer downloads anything.

**What it is not.** Our measurements show that MeshMCP does **not** make a coding agent faster,
cheaper or more complete on questions that name the job or the event (for example "what triggers
job X and what does X trigger"). A capable agent with plain search answered those as well and as
fast without it, and left alone it never called MeshMCP. The value is elsewhere: reviewing what a
branch changes in contracts and flows, checking gRPC callers, handlers and `.proto` changes,
listing every producer and consumer of an event, and giving an exhaustive, source-linked listing
that a human audits. The numbers are in "What we measured" below, with their limits.

---

## What we measured

Every figure here is measured. The agent benchmark and the out-of-sample checks used blind truth
and pass bars written before the runs; the other sections state their own method. The method,
the scoring rules and what each result does not show are in [docs/quality.md](docs/quality.md).

### An agent with and without MeshMCP (three unseen systems)

Question type, fixed: "I must modify job X: give me everything that ends up triggering X, and
everything X triggers to the end of the chain", answered with `path:line`. Systems: PostHog
(Python, Django, Celery, Temporal; about 3M lines of Python), Twenty (TypeScript, NestJS, BullMQ;
about 740k lines of server code), Squidex (C#, .NET, event-sourced CMS; about 127k lines). Three
tasks per system; the truth was built blind by agents that never ran MeshMCP, hand-checked and
re-checked in a second pass. A blind agent configured MeshMCP by following `mesh-mcp agent-guide`.
Model `claude-sonnet-5-5`, 3 runs per task per arm, 81 runs, 13.91 USD in total. The pass bar was
written before the runs.

- **Unprompted use: 0 of 27.** With MeshMCP installed and the routing text that `mesh-mcp init`
  writes into `CLAUDE.md` (arm C), the agent called MeshMCP in none of the 27 runs. The routing
  text tells it that plain search is right for an exact name, and every task names its job.
  Pre-registered verdict, agent alone (A) against arm C: no gain on any of the three systems.
- **Forced use** (arm F: MeshMCP named in the prompt, 1 to 2 calls per run). Recall is the share
  of the truth found by name (lenient scoring); time and cost are medians per run.

| System | Agent alone (A): recall / time / cost | MeshMCP forced (F): recall / time / cost |
| :--- | :--- | :--- |
| PostHog | 0.93 / 49 s / 0.18 USD | 0.95 / 70 s / 0.21 USD |
| Twenty | 0.77 / 57 s / 0.23 USD | 0.70 / 54 s / 0.19 USD |
| Squidex | 0.40 / 32 s / 0.11 USD | 0.40 / 32 s / 0.15 USD |

Strict scoring (name and same file as the truth): PostHog A 0.62, F 0.72; Twenty A 0.77, F 0.70;
Squidex A 0.32, F 0.33.

**Reading.** MeshMCP did not make the agent faster, cheaper or more complete on these questions.
An agent with grep follows job chains whose hops are literal names quickly; where grep fails
(runtime registries, a C# command bus), MeshMCP fails too. Not tested: questions that name
nothing ("what happens when a user cancels"), cross-repository joins, weaker models. An earlier
run (6 smaller tasks, 54 runs, 5.04 USD) was correct in all 54 runs in every arm, MeshMCP was
used in 0 of 18 runs in one arm and 4 of 18 in another, and there was no net cost difference;
with forced use, cost was +13 %, time -8 %, and one task was clearly faster because the answer
was compact and complete.

### The tool alone, without an agent

Strict recall of the expected rows in the tool's own answer, on the same three systems:

- PostHog, zero configuration: 0.75 to 1.0 on 5 of 6 directions (upstream and downstream, three
  tasks), 0 on the sixth; with the blind configuration the result is identical. Index plus 6
  queries took about 60 s, peak RSS about 3.6 GB, index cache 662 MB, cold index 66 s.
- Twenty: 0 everywhere with zero configuration; with the blind configuration, task 2 upstream
  7 of 8 and downstream 4 of 4, task 3 downstream 2 of 3, the rest low.
- Squidex: about 0 with or without configuration. C# has no call facts: the hops are same-file
  guesses and the route, command, aggregate path is not connected.

### Out-of-sample checks (blind truth, blind configuration, bar written before the run)

| Repository | Result |
| :--- | :--- |
| immich (TypeScript) | 0 of 6 tasks pass (control 0 of 6) |
| paperless-ngx (Python, Django) | 0 of 6 pass |
| baserow (Python, Django) | blind configuration 0 of 5, zero configuration 1 of 5 (Django signal receivers) |
| saleor, novu, vendure (blind configuration) | event coverage 2.2 % to 95.1 % after ignore rules (35.6 % raw); task recall mostly unchanged; best in-sample run (after fixes) 2 of 6 |

After fixes designed from the baserow failure (Celery canvas, queue names), the same repository
scores 2 of 5 as an in-sample diagnostic: that is not a generalisation claim. Reading: zero
configuration covers common library calls; a codebase's own dispatch idioms need configuration;
an agent that writes the configuration reaches high coverage numbers mostly through ignore rules.

### Extraction recall at scale

Method: cold regex truth, checked by hand (no pre-registered bar), on 30 public repositories, default configuration:
**541 of 1016 producer and consumer sites (53 %)**; **43 %** on the held-out repositories.
Supported: Axon, Spring Cloud Stream, NestJS CQRS. Partial: NATS, RabbitMQ, MediatR. Minimal:
Kafka clients (26 of 103). Not read: Eventuate Tram, in-house C# typed buses, Dapr, Wolverine,
Debezium, hand-made Python buses. Per stack: [docs/eda-support-matrix.md](docs/eda-support-matrix.md)
(generated; Python Celery and Django signal support was added after that run and is not in it).

### Contracts and determinism

- gRPC golden: 27 hand-written gRPC edges in online-boutique and otel-demo: precision 1.0,
  recall 1.0. bank-of-anthos has no gRPC edges; it only checks that none is invented. Enforced on
  every pull request. This is a regression gate on hand-written regression truth (not blind), not
  a measure of accuracy on your code.
- Event golden corpus (synthetic and example fixtures): 352 true positives, 1 false positive,
  14 false negatives, 36 of 40 chains in order; two runs were byte-identical.
- Indexing the same content twice gives the same index (`scripts/determinism.sh`, a CI gate).

### Performance (kubernetes, 30,526 files)

Method: one machine, measured once (2026-11-19), not a guarantee for your hardware.

Cold ready in 8 to 17 s depending on load; daemon RSS 350 to 380 MB for one view; a second
worktree is ready in 2.5 s (shared cache); 4 concurrent sessions are ready in 8.1 s with one
daemon and about 410 MB in total; incremental reload on 30k files, median 106 ms.

---

## When to use it, and when not to

**Use it for**
- `diff_mesh` in CI or review: what a branch changes in contracts and flows (declarations, RPCs,
  routes, topics, imports), who called or consumed what was removed, and whether a `.proto` change
  breaks the wire format against a Git base.
- gRPC checks: caller, handler and `.proto` for an RPC, across languages.
- An inventory of producers and consumers of a topic or queue, as an exhaustive list a human audits.
- An answer with `path:line` that you can open and verify, including across several repositories.

**Do not expect it to**
- Speed up, cheapen or complete an agent's work on a question that already names the job or the
  event: measured above, no gain.
- Resolve runtime registries, in-house dispatch, topic names built at runtime or C# call chains.
  These come back as "not statically resolved" (or nothing), never as a fact.
- Find every site out of the box: zero-configuration recall is about half of the sites on public
  repositories (53 %, 43 % held out). A codebase's own idioms need `[[engines.contracts.patterns]]`
  or `[[engines.calls.dispatch]]` rules ([SETUP.md](SETUP.md)).
- Act as a language server: no type inference. It records declarations, imports and the contract
  idioms listed in [docs/parser-support.md](docs/parser-support.md); HTTP client calls
  (`fetch`, `axios`, `HttpService`) are not linked to the routes they hit; tests are not linked to
  the code they cover. No MCP tool writes to your files (only `init` and `install-hooks` do).

---

## The ten tools

MeshMCP exposes ten MCP tools.

| Tool | Answers |
| :--- | :--- |
| `smart_search` | Where is a symbol or an HTTP route (`PATCH /events/:id/state`) declared? Returns signatures with bodies stripped, ranked and paginated. |
| `find_dependents` | Who imports or depends on this type, package or contract? One row per declaration, file or dependent package. |
| `analyze_grpc` | Where is this RPC defined, implemented and called? Also checks the `.proto` for wire-format breaking changes against a Git base. |
| `analyze_impact` | What is affected if this RPC, service, topic, event or HTTP route handler changes? One table row per impacted element, marked `INTERNAL`/`EXTERNAL` with edge confidence; `depth` follows re-emissions across hops. |
| `search_docs` | What do our Markdown docs, ADRs and RFCs say about this term? |
| `visualize_mesh` | Per-service topology as Mermaid, JSON or HTML, bounded in size, with zoom (a zoom also lists the service's HTTP routes in Mermaid). |
| `diff_mesh` | What does my branch change in the mesh, and what will it break? Contract-level diff of the working tree against a Git base (declarations, RPCs, routes, topics, imports), the callers and dependents of what was removed or changed, and the wire-format check of every changed `.proto`. |
| `trace_flow` | What does handling this event, route or handler trigger end to end, or what ends up publishing this event? One block per hop: entry site, each resolved call (callee declaration and call site `path:line`), the publish, then the next consumers; per-step and per-chain confidence, bounded and paged by hop; a reverse trace of more than one page lists each place once (`view: places`, `view: hops` for the hops). |
| `event_anomalies` | Where does the event graph look wrong? Topics published but never consumed, consumed but never published, cycles (chains that loop back), abnormal fan-out, test-only consumers and publisher-versus-consumer payload mismatches (TypeScript / JavaScript and Java payload types) in one report; a placeholder, wildcard or dead-letter topic is listed as unresolved, never as an anomaly. |
| `export_asyncapi` | What does the event graph look like as an AsyncAPI 3.0 document, and does it match the declared one? `mode: export`: the observed channels, `send` / `receive` operations with `path:line`, payload schemas where the type is known, one server per known broker; unresolved topics are counted, never exported. `mode: diff`: declared channels, operations, payloads and brokers against the code. |

Arguments, output formats and error handling: [docs/mcp-tools.md](docs/mcp-tools.md).

---

## Installation

**Prebuilt binaries (recommended).** `install.sh` downloads the latest tagged release (pin one with `MESH_VERSION=vX.Y.Z`) for macOS
(arm64, x86-64), Linux x86-64 and Windows x86-64, and falls back to `cargo install` elsewhere:

```bash
curl -fsSL https://raw.githubusercontent.com/VictorAgahi/mesh-mcp/main/install.sh | bash
```

**Connect an agent:**

```bash
claude mcp add mesh-mcp -- mesh-mcp run          # Claude Code
mesh-mcp doctor                                   # config, roots, parsers, daemon, cache, index health
```

**Pilot install from a checkout** (macOS or Linux, x86-64 or arm64; builds locally, downloads
nothing, idempotent):

```bash
git clone https://github.com/VictorAgahi/mesh-mcp.git
cd /path/to/your/workspace
/path/to/mesh-mcp/scripts/install_pilot.sh        # cargo build --release, then init after confirmation
```

It copies `mesh-mcp` and `meshd` into `~/.local/bin`, runs
`mesh-mcp init --auto --write-ide-config` (keeps an existing config, merges `.mcp.json`,
`.cursor/mcp.json` and `.vscode/mcp.json` without removing other servers) and checks the result with
`mesh-mcp doctor --json`. Building needs Rust 1.90 or newer (`rust-version` in `Cargo.toml`) and a C compiler.

The full walkthrough, including configuration of roots, docs vocabulary, custom patterns, skills
and stop rules, is in [SETUP.md](SETUP.md). A five-language example workspace is in
[`examples/polyglot-shop`](examples/polyglot-shop/README.md).

### CLI

| Command | Purpose |
| :--- | :--- |
| `mesh-mcp run [--standalone]` | MCP server on stdio (daemon-backed by default). Refuses to scan `/`, a drive root or your home directory when no config file is found. |
| `mesh-mcp init --auto [--write-ide-config] [--force]` | Generate `.agents/mesh-mcp.toml` from the directory layout (an existing one is kept unless `--force`); optionally write Claude Code / Cursor / VS Code MCP entries and a managed MeshMCP routing section in `CLAUDE.md` / `AGENTS.md`. |
| `mesh-mcp agent-guide` | Print the setup guide for an AI agent installing MeshMCP for you (Markdown). |
| `mesh-mcp coverage [--min 0.90] [--json] [--limit N]` | Publish/consume-like sites found in the source vs sites the graph binds, per root, with the unbound ones as `path:line`. Exit code 2 below `--min`, 3 when nothing was measured. See SETUP.md, "Measuring event coverage". |
| `mesh-mcp doctor [--fix] [--json]` | Diagnose configuration (including custom patterns), index health, socket, daemon version and the config it serves, cache and sandbox; `--fix` repairs what is safe to repair (never the audit log). |
| `mesh-mcp graph [--format html\|mermaid\|mermaid-full\|json\|fingerprint] [--open]` | Service map and event chains (html, mermaid), the full node dump (mermaid-full, json), or a content fingerprint of the index. |
| `mesh-mcp stats [--since 7d\|24h\|all] [--session ID] [--db PATH] [--json]` | Local audit summary: calls per tool and per agent session, `isError` rate, p50/p95 latency per tool, cache hit rate, `meshd` restarts. `MESH_AUDIT_DB` moves the audit database. |
| `mesh-mcp install-hooks` | Install the Git pre-commit hook. |

`-c, --config <path>` is accepted by every command. Logs go to stderr. Under `mesh-mcp run`, stdout carries only JSON-RPC frames.

---

## How it works

```mermaid
flowchart TD
    subgraph Inputs["1. Workspace Roots & Watcher"]
        Config["roots in mesh-mcp.toml"]
        Watcher["File Watcher<br/>(changed files only, held during Git ops)"]
    end

    subgraph Pipeline["2. Indexing Pipeline"]
        Crawl["Crawler<br/>(gitignore-aware, no symlink following)"]
        Guard{"AstGuard Limits<br/>(size, binary, line-length, nesting)"}
        Rejected["Rejected Files List<br/>(surfaced in doctor & tools, never dropped silently)"]
        Parse["Tree-sitter Parse & Extractors<br/>(parallel Rayon workers)"]
        Cache[("SQLite Parse Cache<br/>(persistent per-repository cache)")]
        Reconcile["Fold & Reconcile Edges<br/>(Imports, Implements, CallsRpc, Produces, Consumes)"]
    end

    subgraph State["3. In-Memory State"]
        Snapshot[("Immutable MeshSnapshot<br/>(atomically swapped in memory)")]
    end

    subgraph Serving["4. Query Serving"]
        Server["MCP Server / meshd Daemon<br/>(stdio JSON-RPC)"]
        Agent["AI Coding Agent<br/>(Claude Code, Cursor, etc.)"]
        Answers["Markdown Responses<br/>(strictly capped at 48 KB)"]
    end

    Config --> Crawl
    Watcher -.->|"incremental updates"| Crawl
    Crawl --> Guard
    Guard -->|"within limits"| Parse
    Guard -.->|"exceeds limits"| Rejected
    Parse <--> Cache
    Parse --> Reconcile
    Reconcile -->|"atomically swap"| Snapshot
    Snapshot --> Server
    Agent <-->|"JSON-RPC queries"| Server
    Server --> Answers
```

- **Daemon mode (default).** `mesh-mcp run` is a thin stdio proxy to a `meshd`
  process per Git repository (per workspace outside Git; Unix socket on macOS/Linux, named pipe on
  Windows), so several editor windows and worktrees of the same repository share one daemon. `meshd` is started on demand and exits after 30 idle minutes.
  `mesh-mcp run --standalone` keeps everything in one process (containers, CI).
- **The daemon follows its config.** Edit `mesh-mcp.toml` and `meshd` applies it without a restart,
  at the cost of what changed: display-only keys swap over the running index, a changed custom
  pattern re-extracts only the files it applies to, anything else rebuilds the index from the
  parse cache. The old state keeps serving until the new one is ready ([SETUP.md](SETUP.md#daemon-vs-standalone)).
- **Persistent parse cache.** One SQLite file per Git repository (per workspace outside Git) under `~/.cache/mesh-mcp/workspaces/`,
  with a size quota and LRU eviction, so a restart or a branch switch back to known content does
  not re-parse it.
- Details: [docs/architecture.md](docs/architecture.md).

---

## Languages and libraries

Three tiers, decided by where work goes: **Priority** languages are the ones we keep deepening;
**Existing, best effort** languages are kept as they are, with no further investment; **Formats**
are contract and document sources. "Call facts" are what `trace_flow` needs to follow a call chain
from a handler to a publish: `partial` means calls are recorded only through declared types, injected
fields, imports and the enclosing class (calls on locals and parameters are dropped, there is no
type checker); `no` means the language has none, so a chain can only fall back to the publishes of
the same file, marked `heuristic`. "Measured" repeats results from the section above and from
[docs/eda-support-matrix.md](docs/eda-support-matrix.md); "not measured" means exactly that. What
the extractors recognise is not how accurate they are on your code. Depth, limits and examples per
language: [docs/parser-support.md](docs/parser-support.md).

### Priority

| Language | Extracted (imports, gRPC, events, routes) | Call facts | Main libraries read by default | Measured |
| :--- | :--- | :---: | :--- | :--- |
| JavaScript, TypeScript (`.ts .tsx .js .jsx .mjs .cjs`, scripts of `.vue .svelte .astro`) | imports (tsconfig and `package.json` aliases resolved); gRPC NestJS `@GrpcMethod`, `getService` clients, ts-proto and `@grpc/grpc-js` clients; events; routes | partial | Kafka family (kafkajs, node-rdkafka), Redis, NATS, MQTT, RabbitMQ, BullMQ / Bull, SQS / SNS, Kinesis, EventBridge, Google Pub/Sub, Pulsar, Azure Service Bus, STOMP, NestJS microservices, CQRS, EventEmitter2 and schedules; Express, Fastify, Koa, Hono, NestJS and other controllers, Next.js, Remix, SvelteKit, Nuxt, Astro routers, tRPC, GraphQL | NestJS CQRS 37 of 43 sites; Twenty (NestJS, BullMQ) tool alone: 0 with zero configuration; immich 0 of 6 tasks |
| Python | imports; gRPC servicers and `*_pb2_grpc` stubs; events; routes | partial | confluent_kafka, kafka-python, aiokafka, Celery (tasks, `delay`, canvas), Django signal receivers, pika, aio-pika, kombu, Redis, NATS, SQS / SNS, Google Pub/Sub; Flask and FastAPI routes | PostHog tool alone 0.75 to 1.0 on 5 of 6 directions, 0 on the sixth; paperless-ngx 0 of 6; baserow 1 of 5 zero configuration, 0 of 5 blind configuration |
| Go | imports; gRPC `Register*Server` and `New*Client`; events; routes | partial | sarama, kafka-go, confluent-kafka-go, franz-go, RabbitMQ, NATS, Redis, SQS / SNS, Google Pub/Sub; chi, gin, echo style route calls | gRPC golden 1.0 / 1.0 on 27 hand-written edges (across languages); event recall for Go alone: not measured |
| Java | imports; gRPC `*ImplBase`, `@GrpcService`, stubs; events; routes | partial | Spring Kafka and kafka-clients, Kafka Streams, RabbitMQ, JMS, SQS / SNS, Redis, NATS, Google Pub/Sub, Spring application events and `@Scheduled`, Axon, Spring Cloud Stream; Spring MVC and JAX-RS | Axon 237 of 237, Spring Cloud Stream 118 of 143, NATS (nats.java) 77 of 195, Eventuate Tram 0 of 52 (not read) |
| Rust | imports; gRPC tonic servers only; events; routes | no | rdkafka; axum and actix-web | not measured |
| C# | no imports; no gRPC; events; routes | no | Confluent.Kafka (string-literal topics), MassTransit, NServiceBus, Azure Service Bus, MediatR notifications; ASP.NET attributes | Squidex tool alone about 0; MediatR 21 of 59; in-house typed bus 0 of 37; Wolverine 0 of 14 |

### Existing, best effort (no further investment)

| Language | Extracted | Call facts | Main libraries read by default | Measured |
| :--- | :--- | :---: | :--- | :--- |
| Kotlin | declarations; no imports; `@GrpcService` classes tagged, no clients; events; routes | no | Spring Kafka, kafka-clients, Kafka Streams, Axon, Spring Cloud Stream; Spring annotations | Axon and Spring Cloud Stream rows are shared with Java; otherwise not measured |
| Scala | declarations; one route idiom | no | Akka HTTP routes | not measured |
| C++ | declarations; quoted `#include` as imports; gRPC servers | no | gRPC servers deriving `::grpc::Service` | not measured |
| Ruby | declarations; one route idiom | no | Rails routes | not measured |
| PHP | declarations; one route idiom | no | Symfony, Laravel routes | not measured |
| Swift | declarations; one route idiom | no | Vapor routes | not measured |

### Formats

| Format | Extracted | Measured |
| :--- | :--- | :--- |
| Protobuf | services, methods, messages, imports; the source of truth for `analyze_grpc` and its wire-format check against a Git base | gRPC golden 1.0 / 1.0 on 27 hand-written edges in online-boutique and otel-demo |
| YAML and properties (OpenAPI, AsyncAPI, Spring `application*.yml` and `.properties`) | OpenAPI paths, AsyncAPI channels, properties used to resolve topic names (secrets masked) | not measured |
| Markdown | sections for `search_docs` | not measured |

An in-house convention (an event bus, an outbox table, a publisher that takes its topic from a
registry) can be declared as a regular expression in `[[engines.contracts.patterns]]`; edges
from such a pattern are `heuristic` unless the pattern sets `confidence = "exact"`
([SETUP.md](SETUP.md#custom-contract-patterns)). Ready-made recipes are in
`scripts/bench/eda/recipes/`. A site found never means "nobody else publishes this topic".

---

## Memory, large workspaces and git worktrees

**Measured** (kubernetes, 30,526 files, one root): daemon RSS 350 to 380 MB for one view. On
PostHog (about 3M lines of Python, in the agent benchmark above): peak RSS about 3.6 GB, index
cache 662 MB, cold index 66 s. Do not extrapolate from one repository to another. Not measured: hundreds of roots in one workspace, many
worktrees at once, a `meshd` left running for weeks. Do not point one workspace at hundreds of
repositories without measuring a subset first, and do not give every worktree its own config:
each config is its own daemon, its own in-memory index and its own disk cache. To get your own
number, run `mesh-mcp doctor` (file counts, rejected files, daemon state).

**What is held in memory.** Source files are read, parsed, reduced to facts (declarations, imports,
contract edges, doc sections, properties) and the syntax tree is dropped
([architecture](docs/architecture.md)). The resident state is that graph, not the code. The peak
is reached during the first parallel parse, not at rest. Until the first snapshot is installed, a
tool call answers "still indexing".

**How worktrees behave** (from the code, not from a benchmark):
- Inside a Git repository one `meshd` serves every worktree and config file of the repository
  (socket `meshd-<family_id>`, from the canonical common Git directory plus the binary version,
  `crates/mesh-core/src/identity.rs`). Each worktree is its own **view** with its own in-memory
  graph, so a second worktree adds one graph, not one process; RAM is still one graph per active
  view. Outside Git the daemon is still named by the config file's base directory.
- The on-disk parse cache is one per Git repository (`~/.cache/mesh-mcp/workspaces/<id>/`, quota
  `[cache] max_size_mb`, default 2048 MB), shared by all its worktrees running the same mesh-mcp
  version: a second worktree of the same commit boots on cache hits. A workspace outside Git has
  its own.
- `meshd` exits after 30 idle minutes (`--idle-timeout-minutes`), so a worktree nobody queries does
  not keep its index in RAM indefinitely. A session in each worktree you actively use does.
- The other layout is one config listing several worktrees as `roots`: one process, but every
  listed tree is indexed and identical copies of the same code make answers ambiguous
  ([docs/agent-setup.md](docs/agent-setup.md) says to exclude mirrored copies).
- The watcher follows `.git` files (linked worktrees and submodules) and pauses reloads during
  checkouts and rebases ([architecture §8](docs/architecture.md)).
- Disk adds up too: with the default quota (2048 MB per repository, or per workspace outside Git), twenty
  repositories can occupy up to about 40 GB of cache. Lower `[cache] max_size_mb` when you run many.
- Startup is the peak: several daemons starting at once (after a reboot, say) all run their first
  parallel parse together.
- There is no memory cap or eviction setting; only the disk cache has a quota.
- File watching limits: on Linux and Windows one watch per directory, capped at 2,048 across all
  roots, beyond which the watcher falls back to polling; on macOS one FSEvents stream per root.
  Behaviour with hundreds of roots has not been measured.

**A layout that keeps it bounded** (a suggestion from how the code works, not a benchmarked
recommendation): one config at the parent directory listing only the repositories a task needs as
`roots`, the one checkout you are working in rather than every worktree, and `exclude_patterns` for
the worktree directories you do not want indexed. Then measure with `doctor` and the harness above.

**What you can do to bound it** (these are the configuration levers; their effect on a given
codebase is for you to measure):
- List only the repositories a question needs as `roots`, not the whole disk. A workspace resolving to
  `/` or your home directory with no config is refused.
- `exclude_patterns` prunes directories before they are walked; `.gitignore` is always honoured, so
  ignored build output is never scanned.
- Files over 384 KB (1.5 MB for `.proto`, protobuf-generated stubs and files named exactly `openapi`/`asyncapi` (`.yaml`/`.json`)), with a line over 1 KB, a null byte
  or nesting over 64 are not parsed (listed by `mesh-mcp doctor`).
- `[cache] max_size_mb` caps the disk cache; deleting it is always safe.
- Upper bound of the design: `RepoId` is a `u16`, so at most 65,535 roots.

---

## Security and governance

| Control | What it does | Limits |
| :--- | :--- | :--- |
| **Path jail** (`ValidatedScope`) | Every path argument is Unicode-normalised, cleaned, canonicalised and must fall under a configured root; otherwise the call fails. The crawler never follows symlinks, so a link pointing outside the roots is never indexed. Case-folded comparison on macOS and Windows. | Limits what the tools read; it does not sandbox the process itself. |
| **Network sandbox** (`meshd`, Linux) | After binding its socket, `meshd` installs a seccomp filter on every thread that makes creating IPv4/IPv6 sockets and `io_uring` fail with `EPERM`. `MESH_DAEMON_SANDBOX=required` makes a refused filter fatal. `mesh-mcp doctor` reports whether the running daemon is confined. | Linux only (x86_64, aarch64, riscv64). `mesh-mcp run --standalone` and macOS/Windows are not kernel-confined; there the guarantee is only that the code has no network client. Not a filesystem sandbox. |
| **Secret masking** | Values of keys that look like secrets (`password`, `secret`, `token`, `credential`, `apikey`, …) in YAML and `.properties` files are replaced with `[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]`; the same key-based masking is applied to `key: value` / `key = value` lines in `smart_search` snippets. `.env*`, `*.pem`, `*.key` are excluded from indexing by default. | Keyed on names. A secret assigned to an innocuous name, or embedded in a string literal in code, is not detected. |
| **Prompt-injection filtering** | Indexed Markdown is scanned for known injection phrases and chat-template markers, which are replaced before `search_docs` returns them. | A fixed phrase list, not a classifier. |
| **Audit log** | Unless disabled (`cryptographic_audit_trail = false`), every tool call, including refused and invalid ones, is appended to a local SQLite database (`~/.cache/mesh-mcp/audit.db`, mode `0600`) with a SHA-256 hash chain covering timestamp, session, tool, argument digest, status, files accessed and redaction count. `mesh-mcp stats` summarises it locally. | The chain is a plain SHA-256 (no secret key): it reveals an accidental or partial edit, not a local user who rewrites the file and recomputes every hash. A user can also delete it or cut its tail. Copy it to external append-only storage if you need evidence. No compliance certification is claimed. |
| **Stop rules (RSAH)** | `[engines.policy.stop_rules]` names guarded paths. With `read_governance_mode = "enforce_refusal"`, tool calls about a guarded path return a structured refusal telling the agent to stop and hand off to a human; `audit_warn` only logs. | The default (`allow_all`) never refuses reads, and no shipped tool writes anything, so refusals only occur if you opt in. |
| **Pre-commit hook** | `mesh-mcp install-hooks` installs a Git hook that rejects a commit staging both `.proto` files under the configured `proto_dirs` and service source files (contract first, consumers after). | Only that one rule; does nothing when `proto_dirs` is not configured; bypassable with `git commit --no-verify` like any client-side hook. |

Details: [docs/architecture.md](docs/architecture.md) (jail, sandbox, audit) and
[docs/governance-rsah.md](docs/governance-rsah.md) (stop rules, skills, hook).

---

## Status and known limitations

- **Version 1.0.0.** Single Rust workspace (`mesh-core`, `mesh-parsers`, `mesh-server`,
  `mesh-daemon`); pull-request CI runs formatting, strict Clippy, and the test suite on Linux, plus
  the determinism and golden-corpus gates; macOS and Windows run weekly and never block a merge.
- The measured limits are in "What we measured" and "When to use it" above; the open ones per
  stack are in [docs/eda-known-limits.md](docs/eda-known-limits.md).
- Extraction is pattern-based per language and framework. Code that reaches a service through
  reflection, dependency-injection strings, a runtime registry or generated code outside the
  workspace is not linked. Edges carry a confidence (`exact`, `heuristic`, `ambiguous`) so the
  reader can weigh them. A zero is worded as "not statically resolved in the indexed roots", never
  as proof of absence.
- Files over 384 KB (1.5 MB for `.proto`, protobuf-generated stubs and files named exactly
  `openapi`/`asyncapi` (`.yaml`/`.json`)), with a line over 1 KB, a null byte in the first 4 KB, or
  nesting deeper than 64 are not parsed. They are listed by `mesh-mcp doctor`, and rejected source
  files are named in the `smart_search` / `find_dependents` results whose scope covers them.
- File watching: one recursive FSEvents stream per root on macOS; per-directory watches on Linux
  and Windows, where very large trees can exhaust `inotify` watches (`doctor` checks the limit).
- The network sandbox exists on Linux only (see above).

### Versioning

Version numbers restart at 1.0.0. Earlier releases (the 8.x line and before) and their tags were
removed. If you installed 8.x, reinstall with `install.sh`, which takes the latest release.

---

## Documentation

| Document | Contents |
| :--- | :--- |
| [SETUP.md](SETUP.md) | Installation and configuration walkthrough, config reference, troubleshooting. |
| [docs/mcp-tools.md](docs/mcp-tools.md) | Tool schemas, output formats, error codes. |
| [docs/parser-support.md](docs/parser-support.md) | What each language and file format contributes to the graph, by tier and level, and where it stops. |
| [docs/eda-support-matrix.md](docs/eda-support-matrix.md) | Measured event extraction per stack, generated from the benchmark. |
| [docs/eda-known-limits.md](docs/eda-known-limits.md) | What is not read and why, with an example per limit. |
| [docs/architecture/](docs/architecture/README.md) | Step-by-step architecture guide, no Rust required. |
| [docs/architecture.md](docs/architecture.md) | Architecture reference: snapshot model, indexing, parser guards, jail, daemon, cache, sandbox, audit. |
| [docs/governance-rsah.md](docs/governance-rsah.md) | Stop rules, RSAH refusals, project skills, pre-commit hook. |
| [docs/quality.md](docs/quality.md) | Measurements: method, results, limits, what is not measured. |
| [docs/benchmarks.md](docs/benchmarks.md) | The measurement harnesses and how to run them. |
| [docs/development.md](docs/development.md) | Building, testing, adding a language or a JS / TS framework, `doctor`, daemon config reload. |
| [docs/agent-setup.md](docs/agent-setup.md) | Setup guide written for an AI agent installing MeshMCP (`mesh-mcp agent-guide`). |
| [CHANGELOG.md](CHANGELOG.md) | Release notes. |

## Contributing

The architectural invariants a change must preserve are in [CLAUDE.md](CLAUDE.md) and
[AGENT.md](AGENT.md); task-specific guides for coding agents are in
[`.agents/skills/`](.agents/skills/README.md).

---

## License

Dual-licensed under the [Apache License, Version 2.0](LICENSE-APACHE) or the
[MIT license](LICENSE-MIT), at your option.
