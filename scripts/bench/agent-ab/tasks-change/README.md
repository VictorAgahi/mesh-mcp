# tasks-change: "modify an event" experiment (ticket 86, arms A, F, H)

Question: when an agent must CHANGE an event in an event-driven multi-repository system, does MeshMCP help it update every place
that has to change (code in other repositories), compared with the same agent using only its shell? Not a search benchmark: the
agent edits files and the checker counts how many required places it changed correctly. No model judge. **No paid run is part of this ticket.**

## Tasks (frozen before any mesh-mcp output; `tasks.py`, truth in `expected/`)

| id | system | event | change | required sites (repos) |
|---|---|---|---|---|
| CH-MM | mmddd (C#, MediatR, bus) | `NewUserRegisteredIntegrationEvent` (Registrations announces; Administration, Meetings, Payments consume) | rename property `Login` to `Username`, constructor parameter too | 4: the event class, 3 handlers (4 repositories) |
| CH-DR | drestaurant (Kotlin, Axon) | `RestaurantOrderCreatedEvent` (restaurant produces; order saga and the application's read model consume) | rename property `restaurantOrderId` to `orderId` | 4: declaration in core-api, the aggregate's own state rebuild, the saga, the read-model handler (4 repositories) |

The prompt names the event and the change, never a tool, never a consumer, and ends with "If you cannot do everything, still make the changes you can."
Both events were picked by the number of consumer repositories in tasks-multi2's frozen expected lists (`EXPECTED_MM1`: 3 consumer repositories,
the most of any event; `EXPECTED_DR1`: `RestaurantOrderCreatedEvent` reaches 2 other repositories, as the courier events do, and is the one whose
consumers need a different edit in each). A rename (not "add a required field") because a new field needs invented data at the producer and
invented semantics in every consumer, which a checker could not read without a model.

Why these sites, read from source (not from mesh-mcp): `grep -rn` of the property over every file of the split repositories (tests included):
- CH-MM: `notification.Login` appears exactly once in each of the three handlers, the declaration is the property, the constructor parameter and its assignment;
  the producer (`NewUserRegisteredPublishEventHandler`) passes the arguments by position, so it needs no edit. Decoys: `Login` exists in the domain event, the
  commands, entities, DTOs and SQL of every module (dozens of lines, tests included); only the integration event's property changes.
- CH-DR: `event.restaurantOrderId` is read in `RestaurantOrder.on` (the aggregate rebuilding its own state, in the producer's repository) and in the read-model
  handler. The saga (`OrderSaga`) associates through the property **by name in a string**, `@SagaEventHandler(associationProperty = "restaurantOrderId")`: after the rename that
  must become `associationProperty = "orderId", keyName = "restaurantOrderId"` (the association key set with `associateWith("restaurantOrderId", ...)` keeps its name). Left
  alone it compiles and silently never fires: the one site a compiler cannot find. Decoys: the command `CreateRestaurantOrderCommand.restaurantOrderId`, the query `FindRestaurantOrderQuery.restaurantOrderId`,
  the saga's local variable and `keyName` strings, which must not change.
- No test file of either split system refers to the changed property of the event (checked by the same grep), so no test needs an edit. Not in any split repository: the other six application variants of the DR system (as in tasks-multi2).

## Scoring (`tasks.py check TASK`, run by `run.py` as `success_cmd` in the task directory)

Per required site (`expected/<TASK>.json`: repository, path, `must` regexes, `must_not` regexes): the file differs from HEAD, every `must` matches and no
`must_not` matches (the `must` list also holds lines that must stay intact, such as the command's `restaurantOrderId`). Printed JSON: `recall` (main score, sites ok over 4),
`precision` (touched files that are required sites over touched files; `obj`, `bin`, `target` output ignored), `touched`, `missed` with the reason, `extras`
(touched files outside the required set, counted, not penalised), `decoy_damaged` (extras whose changed lines match the task's decoy pattern, e.g. a renamed `Login` elsewhere) and
`ok` (every site right and no decoy damage; the exit code). Verified with a reference change (`tasks.py selftest --workspace WS`: recall 0 on the clean workspace, 1.0 and no extra
after the reference change) and by `test_tasks.py` (partial change, decoy rename, compile-only saga rename, build output, half-renamed handler).

Build check: **not available offline**. `dotnet build --no-restore` of a split MM module fails (`TargetFramework ''`: the upstream `Directory.Build.props` and
`Directory.Packages.props` are not in any split repository); `mvn -o compile` of a DR repository fails (non-resolvable parent `drestaurant-libs`, not split either).
The score is the textual check above. Making either build work needs the unsplit solution and the package caches (the network), so it was left out.

## Arms (`../run.py`)

- A: shell only (unrestricted shell, the default). F: MeshMCP loaded and named by the FORCED sentence, shell too. H: A plus the context below, put before the task; no server.
- H context (`context/<TASK>.txt`, put in tasks.json by `prepare`): the verbatim output of ONE `trace_flow` call, `target` = the event, every other argument default (forward), from
  the frozen binary `~/bench-big/mesh-mcp-29271d5` (`mesh-mcp 8.0.1`, p9/base after #208), generated by `tasks.py context TASK` AFTER the truth was frozen (commit b22bb8e) and stored as is.
  The prompt shows it under a fixed header (`run.py` `HOOK_HEADER`). Sizes: CH-MM 1623 characters, CH-DR 4282 (the first page of 218 hops, 6 shown; forward only, so the
  declaration and the producer are not in it; MM: the 3 consumer files with line numbers, DR: the saga and the read-model handler among noise from other events).
- The index is built in under a second on these workspaces, so there is no warm home (`tasks-eda-big/warm.py` is not needed here).

## Protocol

Workspace: `python3 -I tasks.py prepare ~/bench-change/ws` copies the 13 multi2 split repositories (clone of `~/bench-ws/multi2/ws`, commits asserted equal to
tasks-multi2's `SPLIT_COMMITS`, the origin remote removed; 13 MB, the source workspace is never written) to `WS/run/mmddd` and `WS/run/drestaurant` (the agent's cwd, alone with
its sibling system), and `WS/meta/{ch-mm,ch-dr}.toml`, `WS/meta/tasks.json` (outside the agent's cwd and its parent; `run.py` `outside_paths` also flags any tool input that names `tasks-change`).
`--reset-worktree` restores every repository before each run; the check runs right after the agent, before the next reset.

12 runs = 2 tasks x 3 arms (A, F, H) x 2 reps, model claude-sonnet-5-5, cap 6 USD per run (expected about 1 to 2 USD per run; the cap alone would be 72 USD):

```bash
python3 -I test_tasks.py && python3 -I ../test_run.py && python3 -I tasks.py selftest --workspace ~/bench-change/ws
mkdir -p ~/bench-change/results                      # outside the workspace's parent
# dry run (no --execute); the paid run needs the lead's go and MESH_AB_APPROVED_RUNS=12
python3 -I ../run.py --tasks ~/bench-change/ws/meta/tasks.json --arms A F H --reps 2 --results ~/bench-change/results/results.jsonl \
  --exclude-claude-md "$HOME/.claude/**" --mesh-binary ~/bench-big/mesh-mcp-29271d5 --mesh-config UNUSED_EACH_TASK_HAS_ITS_OWN \
  --model claude-sonnet-5-5 --max-budget-usd 6 --reset-worktree
```

## Pre-stated reading (fixed before any run)

Main score: mean site recall per arm over the two tasks and both reps. **H or F counts as better than A only if its mean site recall is at least 0.15 above A's**
(0.15 of 4 sites is 0.6 of a site per run). Otherwise: no demonstrated difference. Secondary, reported not used: precision, `decoy_damaged`, cost, turns, whether the
saga site was changed in CH-DR (the discriminating one), mesh calls in F.

## Limits

- Four sites per task and four runs per arm and task: recall moves in steps of 0.25, a run is a coin on one site. An indication, not a test.
- CH-MM is greppable (one class name finds all four sites); a ceiling of 1.0 for A is plausible there. CH-DR's saga string is the case where an index of consumers
  helps less than reading the code.
- Both systems are in the event benchmark corpus (not held out), public GitHub projects, split by tasks-multi2 (one build tool per module is lost).
- No compile or test check offline (above): a syntactically broken edit that keeps the regexes true would pass.
- The checker is outside the workspace but readable; check `outside_paths` of each row.
