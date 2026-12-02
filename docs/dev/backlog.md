# Backlog

Ranked: take from the top. MUST = needed for 1.0.0 (criteria in [`vision.md`](vision.md)). A new MUST replaces work of
the same size. Defects not reproduced since they were written are marked `repro first`. Site counts for `Lnn` rows come
from [`../eda-known-limits.md`](../eda-known-limits.md) (16-repository run, older than the current readers).

## MUST

| # | item | why |
| --: | :-- | :-- |
| 2 | Consume site line does not name the topic (552/1729 on the corpus: annotation above the signature, placeholder, variable). Needs a decision: keep the line, or add the topic line | cheap to read |
| 3 | L20: no exact duplicate reproduced; `${...}` resolves to the value of every application, not the site's own | never false |
| 4 | Compact `trace_flow`: distinct step sequences, file table, one proof line per step, limits stated (reuse the `p9/49-ask-mesh` prototype and its query set) | R5; one trace reached 47 KB |
| 5 | Precision: an email address read as a topic (L19), Spring lifecycle events (L18) | never false |
| 6 | Multi-repository agent tasks, truth established without MeshMCP | blocks level 2, level 3, R9 |
| 7 | Rewrite the product instructions around the question ("what does X trigger, who reacts") | tool called 0/18 unprompted |
| 8 | Recall: type registrations (`AddSubscription<E,H>`, `SubscribeToIntegrationEvent<T>`, `IConsumer<T>`) (L07, L08) | about 39 sites, T1 |
| 9 | Recall: wrapper inference through the call graph, confidence heuristic (L12, L17) | about 24 sites, T1 |
| 10 | R8: installs on 8.0.1 versus a 1.0.0; install script and tags; `releases/latest` serves the tagged v8.0.1 although README and SETUP say rolling build of `main`; the old repository name `VictorAgahi/causalmesh` is still in docs and `Cargo.toml` | release |
| 11 | Flaky `meshd` test `never_cross_talk` (2 of 8) | R1 |
| 12 | `platforms.yml` has never run | R1 |

## SHOULD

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

- `visualize_mesh` shows the NATS wildcard `orders.>` as `[REDACTED_SECRET]`.
- A topic left out by `event_depth` reads "already traced" when a second hop publishes it.
- `analyze_grpc` misses the Node server of CurrencyService.
- vendure events carry the wrong broker label; imported constant `QUEUE_NAME` reported as `queue_name`.
- Python producer reported on the function line.
- Kotlin Axon handlers fall back to same-file hops; MediatR `AddDomainEvent` counted without a package reference.
- Short answers for the other tools; more useful empty answers.
- WebSocket, SSE and notification outputs are not modelled (grep only, not verified).
- Library precision judged on 38 sites only; truth scanner gaps listed in `scripts/bench/eda/results/FRESH.md`.

## Housekeeping

- `p9/49-ask-mesh` (prototype, gate 3 results) exists only on this machine: push or drop.
- Old worktrees, branches and `stash@{0}`: review, then remove.
