# Gate 3 of `ask_mesh`: agent A/B task set 9.1 (frozen before any run)

Four read-only questions on public repositories, judged by exact set equality (`tasks.py check`; a partial answer
fails). Truth: sources read and searched at the pinned commits, without mesh-mcp. **No run has been made.**
The old six tasks (9.0) are diagnostics and prove nothing about `ask_mesh`.

| id | repository (commit) | question | what it tests | graph coverage before the runs |
| :-- | :-- | :-- | :-- | :-- |
| E1 | eShop (`3c6e531`) | every integration event published, directly or not, after `OrderStatusChangedToAwaitingValidationIntegrationEvent` | a chain across services through MediatR commands and domain events; a stock rejection publishes nothing | none: the event bus is not read, `ask_mesh` answers "no consumer resolved" (365 B). **The case where the tool is expected to lose.** |
| K1 | sample-spring-kafka-microservices (`ca888d1`) | per service, topics published and read | three workspace roots; a Kafka Streams topology beside `@KafkaListener` | 8 of 8 links in the first answer (2 KB) |
| G1 | nats.go (`88c4074`) | which example programs would receive a message on `orders.new`, wildcards included | wildcard subjects: text search on the name misses `orders.>` and `>` | 4 of 4 directories (1.6 KB against 6.5 KB for `trace_flow`) |
| C1 | nest-cqrs-example (`5e920b8`) | everything that follows `KillDragonCommand` | a 31-file repository, small enough for text search: a control | the whole chain (0.5 KB) |

The coverage column comes from one `ask_mesh` call per entry event, made without an agent after the tasks were
written. Nothing was edited afterwards.

**Not held out.** These repositories belong to the event corpus the extraction was developed on. Only the
aggregate gate-2 numbers were looked at for them (no per-repository reading), and nats.py, nats.java and
nestjs-boilerplate-microservice, whose `ask_mesh` output was read while debugging, are not used. Whoever wrote the
tasks knows the tool. Four tasks and three repetitions give an indication, not a savings figure; one model.

## Arms (all interleaved per task and repetition by the runner)

- **A**: no MeshMCP.
- **C**: `ask_mesh` build connected, with the routing text (`routing-askmesh.md`: the text `init --write-ide-config`
  writes plus one `ask_mesh` line). No forcing. Measures whether the instruction gets the tool used.
- **D**: as C without the routing text, and `suffix-D.txt` appended to the prompt: call `ask_mesh` first. Measures what
  the tool is worth when it is used.
- **E**: as D with `trace_flow` in the sentence (`suffix-E.txt`). The current tool on the same event: the
  counterfactual of adding `ask_mesh` to 9.0.0.

The same file `mesh-mcp` (built `--features ask-mesh`, thin LTO) serves C, D and E, so all eleven tools are connected.
D and E are diagnostics: the product does not force a call.

## Decision rule (written before the runs, applied by `report.py`)

Medians of 3, D against A. **GO** (integrate `ask_mesh` in 9.0.0) only if every line holds:

- (a) success of D not below A on any task;
- (b) searches and reads (`Grep`, `Glob`, `Read`, `Bash`) left after the `ask_mesh` call in D, summed over the four
  task medians, are fewer than all of A's;
- (c) cost **and** wall time lower, with separated ranges (the largest D value below the smallest A value), on at
  least 2 of K1, G1, C1;
- (d) on E1 (not covered) D costs at most 1.5 times A: a call that finds nothing must stay cheap;
- (e) on no task D costs more than 1.5 times A;
- (f) the four-task cost of D (sum of medians) is below E's: otherwise the tool adds nothing over `trace_flow`.

Otherwise **NO GO**: `ask_mesh` stays unexposed and its size gains go into `trace_flow`. Arm C is reported and
decides nothing about the tool: if `ask_mesh` is called in 0 of 12 C runs the instruction is rewritten before release.
Incomplete cells (under 3 `ok` runs) give no verdict. Per-task numbers are always shown; nothing is pooled in the
rule beyond the sums named above.

## Run

```bash
python3 tasks.py prepare ~/bench-ws/ab-9.1          # repo copies at the pinned commits, configs, prompts
./campaign.sh                                       # dry run (default): plan, ceiling, example command
EXECUTE=1 MESH_AB_APPROVED_RUNS=48 ./campaign.sh    # paid run, only once approved
python3 report.py ~/bench-ws/ab-9.1/results.jsonl   # the decision rule
```

The per-task `mesh_config` of `tasks.json` overrides `--mesh-config`. Ceiling `CEILING` (default 12 USD of reported
cost, checked before each run) and `--max-budget-usd 1` per run; a rerun resumes. Started from inside a Claude Code
session, the script drops its `CLAUDE*` variables first.
