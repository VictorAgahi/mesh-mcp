# Backlog

Ranked: take from the top. MUST = needed for 1.0.0 (criteria in [`vision.md`](vision.md)). A new MUST replaces work of
the same size. Defects not reproduced since they were written are marked `repro first`. Site counts for `Lnn` rows come
from [`../eda-known-limits.md`](../eda-known-limits.md) (16-repository run, older than the current readers).

## MUST

| # | item | why |
| --: | :-- | :-- |
| 2 | Consume site line does not name the topic (552/1729 on the corpus: annotation above the signature, placeholder, variable). Needs a decision: keep the line, or add the topic line | cheap to read |
| 8 | Recall: type registrations (`AddSubscription<E,H>`, `SubscribeToIntegrationEvent<T>`, `IConsumer<T>`) (L07, L08) | about 39 sites, T1 |
| 9 | Recall: wrapper inference through the call graph, confidence heuristic (L12, L17) | about 24 sites, T1 |
| 10 | R8: installs on 8.0.1 versus a 1.0.0: decisions in the R8 section below (numbering, cache schema in the file name, daemon meta name); install script, README, SETUP and repository name already fixed | release |
| 11 | Flaky `meshd` test `never_cross_talk` (2 of 8) | R1 |
| 12 | `platforms.yml` has never run | R1 |
| 17 | Value before routing (user decision 2026-12-02). #195, #196, #197 made MeshMCP read the three grep-weak shapes (10/10, 5/5, 5/5); the A/F run on `scripts/bench/agent-ab/tasks-17` (#198) then gave 18/18 correct, arm A 0.077 $ and arm F 0.084 $ per run, MeshMCP called in 4 of 9 F runs: on single-repository questions a capable agent answers with a few targeted greps, with or without the tool (`tasks-17/RESULTS.md`). Multi-repository pilots (ticket 83, `scripts/bench/agent-ab/tasks-multi2/RESULTS.md`, 1.78 $, n=1 per cell): MM2 A/F/T all fail F1 0.95 (0.906, 0.906, 0.900; A 0.29 $, F 0.21 $ with 0 MeshMCP calls, T 0.47 $ with 22), DR1 A and T both exact (0.14 $ against 0.31 $): an agent with grep ties or beats the tool at half the cost, and forced onto the tool it reaches the tool's own coverage. Full run (24 $) not run. Next is a user decision: stop routing work, or close the reader gaps below first | T2, R9 |
| 15 | A `${key}` that no two files set differently stays exact when a configuration file of the site's application tree failed to parse, unless the failed file sits in the same directory (keys two files set differently are fixed by #182; found by its round 4 review) | never false |

## R8 decisions needed

Measured on 2026-12-02 against the GitHub releases and the code (ticket 56, item 10). Fixed in that PR: `install.sh` accepts
`MESH_VERSION=1.0.0` (adds the `v`), a pinned version falls back to `cargo install --tag`, the rolling release can no
longer take the `releases/latest` flag (`make_latest` in `release.yml`), the docs name the tagged release, the old repository
name is gone from URLs we own. Nothing in the crates compares versions by order: every check is string equality
(`warn_on_daemon_version_mismatch`, `check_sibling_meshd_version`, `check_daemon_version`, cache key, socket name). There is no
self-update and no update check, so an 8.0.1 install never learns that 1.0.0 exists and `install.sh` never compares.

1. **How to number the release against 8.0.1.** Tags `v8.0.1` ... `v1.0.0` are accepted by `release.yml` (`v*.*.*`) and GitHub
   marks the newest published release Latest by date, not by number, so `releases/latest` serves 1.0.0 once it is tagged.
   Anything that sorts by version ranks 8.0.1 above 1.0.0 (`git tag --sort=-v:refname`, `cargo` or Dependabot on a tag, a
   future package manager, any user script comparing versions).
   - A. Ship 1.0.0 as chosen, document the rollback (`MESH_VERSION=v8.0.1`). Cheap; ordered tooling is wrong forever.
   - B. Ship 9.0.0 (next higher). Every tool agrees; gives up the 1.0.0 name the vision file sets.
   - C. 1.0.0 as the product name, crate and tag `9.0.0`. Two numbers to explain.
   Recommendation: A only if no tool of ours or the users sorts by version (none found); otherwise B. The user decides.
2. **Shared parse cache across the two versions.** The cache directory is keyed without the version
   (`cache_family_id`), and a database whose `PRAGMA user_version` differs from the binary's `SCHEMA_VERSION` (12 in
   8.0.1, 39 today) is dropped and recreated on open. An old 8.0.1 session left running next to a 1.0.0 one makes each
   open wipe the other's cache (cold boot every time). Option: file name carries `SCHEMA_VERSION` (small code change, own
   ticket). Recommendation: do it before 1.0.0, or say in the release notes to close old agent sessions.
3. **Orphaned 8.0.1 `meshd` after an upgrade.** The socket and the `.meta` file are keyed by `workspace_id`, which hashes
   the version; a 1.0.0 `doctor` and `warn_on_daemon_version_mismatch` look at the 1.0.0 id only, so they cannot see or
   stop the 8.0.1 daemon (the mismatch warning can only fire for a record written under the same id). The installer now
   prints `pkill meshd`. Option: a version-free meta name (own ticket). Recommendation: yes, small.
4. **Keep the rolling `latest` release?** Nothing fetches it (`install.sh` treats `latest` as GitHub's alias) and the docs no
   longer promise it. It stays a moving build of `main` with `make_latest: false`. Recommendation: remove it from
   `release.yml` after 1.0.0 (one run per merge less).
5. **Linux arm64** has no prebuilt asset (not built by `release.yml`); `install.sh` builds from source there, `latest` from the
   default branch, not from the release. Add the target or leave it documented.
6. Renaming `com.causalmesh.mcp` (launchd label, `deploy/`) and the `CausalMesh` banner/strings would change an identifier
   users may have loaded; left as is. Decide with 1.0.0 naming.

## SHOULD

- C# read-model projector `When(XEvent)` methods are not read (MMDDD `Payments`, 17 handle lines of the 99 in MM2; no agent arm
  found them either): ticket 83 in progress (tasks-multi2 RESULTS.md).
- MM1 0 of 8 (tool alone, 4e9da39): the integration events go through `IEventsBus` and are not read as published, by decision L07.
- DR2: 15 extra `handle` lines from the tool alone (4e9da39, precision 0.776, F1 0.874): the `@EventSourcingHandler` rows of the
  aggregates (`CourierCreatedEvent`, `CourierOrder{Assigned,Created,Delivered,NotAssigned}Event`, `CustomerCreatedEvent`,
  `CustomerOrder{Created,Delivered}Event`, `Order{Delivered,ReadyForDelivery,Rejected,VerifiedByRestaurant}Event`,
  `RestaurantCreatedEvent`, `RestaurantOrder{Created,Prepared}Event`), each listed as a consumer in its own repository.
- `java.rs` topics (#201 review round 2): `enclosing_class` / `outer_class_of_anonymous` (java.rs:834, :861) climb past a
  nested `enum` / `interface`, so their methods read the outer class's instance `@Value` fields (false topic,
  pre-existing); one `send` in nested anonymous classes is reported by every enclosing `run()` (300 chains of 30: 3,601
  rows vs 1); the anonymous-class shadow check clones the visible map and calls `local_at` per `@Value` name per frame
  (3-4.5x slower on hostile shapes, bounded); `jvm_brokers.rs:676` `names()` is still method-wide (same shadow shape).
- Hostile Java tests call `extract()` with the 2 s wall-clock parse budget and fail "must parse" under load
  (`java_spring_publish.rs:11`, :500): use `extract_with_budget` with a large budget in hostile tests.
- Event topics are shown lower-cased (`pizza_status`, `library-events.retry`) while broker names are case-sensitive
  (`PIZZA_STATUS`): show the name as written at the site or in the config (tasks-17 RESULTS.md).
- Python topics (#196, #202 reviews): a yaml/json config loader is not read (only `configparser` INI mappings are). A
  function-local scope is not modelled for a `match` capture, a local import or a `nonlocal` rebinding in a nested
  function (they do not shadow); a comprehension or lambda variable shadows the whole enclosing function (an extra
  unresolved site, never a wrong topic).
- Credential-NAMED topics (for example `Orders.Api_Key_ZQ7731`) print verbatim in the matrix, `trace_flow`, the flow view, the
  topology and `event_anomalies`: `anomalies::shown_key` and `member_consts::name_is_printable` have no credential-name rule,
  only `flow_graph::shown_topic_text` does. Unify the gates. The matrix Element cell (`markdown.rs`) and the "Chain ends" notes
  of `trace_flow` also print token-shaped site and declared-row names as written (`node.name`), before and after ticket 77.
- Python topics (#196 review): a function-local rebinding still reads the module value; a yaml/json config loader is not
  read; a camelCase yaml key read via the loader stays unresolved.
- Python `send(msg, topic=t)`: `first_arg_value` takes the first positional over the `topic=` keyword, so `t` is
  missed (pre-existing, #202 round 3). Prefer the `topic=` keyword when present.
- Recall: framework pattern packs detected from manifests: Eventuate Tram (L03, 52), Debezium, SmallRye, Pulsar,
  Camel (L13, 30), Kafka Streams rest (L02, 23), Dapr (L10, 21), Wolverine (L09, 14).
- `doctor` suggests patterns for messaging-looking code nothing matched.
- Name resolution (constants, enums, config) (L16): 70% of missed development sites have no literal name.
- PreToolUse hook on text search when the pattern is an indexed event: reminds, never blocks; watch latency.
- One small always-loaded tool (client support not verified).
- A nearer non-Celery `config.py` does not shadow a farther one.
- Health counters accumulate across reloads (`repro first`).
- `trace_flow` has no `declared_gap_note`; `files_const_capped` counted, never shown; an `analyze_impact` end note
  can be cut by the 48 KB cap (all `repro first`).

## COULD

- `operator_leak` flags the CLI's own plugins (`cc-plugin-*`) as a leak: true on all 6 rows of the backlog 14 pilot
  (RESULTS.md); add them to the built-in baseline.
- Agent runs (#189 leftovers): the auto-memory directory of a task workspace (`~/.claude/projects/<slug>/memory`) is a
  possible channel between runs; `--mcp-config` through `--claude-arg` is still accepted and never sets `operator_leak`;
  the refusal message says "permission-bypassing" for a context-widening flag.
- `visualize_mesh` shows the NATS wildcard `orders.>` as `[REDACTED_SECRET]`.
- A topic left out by `event_depth` reads "already traced" when a second hop publishes it.
- `analyze_grpc` misses the Node server of CurrencyService.
- vendure events carry the wrong broker label; imported constant `QUEUE_NAME` reported as `queue_name`.
- Python producer reported on the function line.
- Kotlin Axon handlers fall back to same-file hops; MediatR `AddDomainEvent` counted without a package reference.
- Short answers for the other tools; more useful empty answers.
- WebSocket, SSE and notification outputs are not modelled (grep only, not verified).
- Library precision judged on 38 sites only; truth scanner gaps listed in `scripts/bench/eda/results/FRESH.md`.
- A folded `trace_flow` member keeps only its first "already traced" pointer and does not name the topic (#183 review, nothing false).
- `${key}` resolution: with relative config paths, a template of the owner hides a root-level strong value (tests only, the
  indexer passes absolute paths); entries dropped by `MAX_ENTRIES_TOTAL` can drop the nearby file that would make an answer
  weak; Windows paths not tested (#182 review).
- A YAML file under an application root that fails to parse (a Helm template) makes every scoped key of that application
  weak: watch recall on Helm-heavy repositories.

## Housekeeping

- `scripts/golden/response_sizes.py` fails under `python3 -I` (imports `score_events` from its own folder): run it without `-I`.
- `p9/49-ask-mesh` (prototype, gate 3 results) exists only on this machine: push or drop.
- Old worktrees, branches and `stash@{0}`: review, then remove.
