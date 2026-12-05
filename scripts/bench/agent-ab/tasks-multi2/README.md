# Multi-repository A/F task set "tasks-multi2" (ticket 80, frozen before any run)

Four read-only questions over two systems split into one git repository per module or library: an exact set (MM1, DR1)
and an inventory scored by F1 (MM2, DR2) for each system. Truth: sources read at the pinned commits, without mesh-mcp
(evidence per item: `DERIVATION.md`). Purpose: arm A (no tool) against arm F (the prompt names MeshMCP), as `tasks-17`,
on questions whose answer spans several repositories and tens of sites. One pilot (MM2, arms A and F) has been run, results outside the repository; the full matrix has not.

## Workspace

`tasks.py prepare WS` builds two directories under `WS`, each repository one commit with fixed identity and date, its
tree asserted equal to the upstream tree `<sha>:<path>` and its commit asserted equal to `SPLIT_COMMITS`:

| system | upstream @ commit | split repositories (`WS/<system>/<name>`) |
| :-- | :-- | :-- |
| `mmddd` | modular-monolith-with-ddd @ 91c8ef24b4cb (C#, MediatR) | `Administration`, `Meetings`, `Payments`, `Registrations`, `UserAccess` (`src/Modules/<X>`), `BuildingBlocks` (`src/BuildingBlocks`) |
| `drestaurant` | digital-restaurant @ 920248e62c5b (Kotlin, Axon) | `drestaurant-order`, `-courier`, `-customer`, `-restaurant`, `-accounting`, `-core-api` (`drestaurant-libs/...`), `drestaurant-microservices-rest` (`drestaurant-apps/...`) |

An MM task runs in `WS/mmddd` and a DR task in `WS/drestaurant` (`repo` of the task), so an agent sees one system only; the
per-task mesh config `cfg/<task>.toml` lists that system's repositories as roots. Not split (not in any repository): the
upstream `src/API`, `src/Database`, `src/Tests`, solution and `Directory.*` files (MM), the other six application
variants, `drestaurant-documentation` and the root `pom.xml` (DR). `drestaurant-accounting` holds a `pom.xml` and no
code (a decoy: a context that exists and does nothing); `drestaurant-core-api` declares all the shared event classes (the four courier `...InternalEvent` classes are declared in `drestaurant-courier`)
and publishes and handles none (a second decoy). `BuildingBlocks` carries the bus and publishes nothing of its own.

## Tasks (prompts in `tasks.py`, no tool named, `ANSWER.txt` one item per line)

**The prompts ask by behaviour and name no mechanism** (decision of the user, taken after the first draft and before any run).
The first draft named `AddDomainEvent`, `INotificationHandler`, `@EventHandler`, `@SagaEventHandler` and `apply`, so a few
greps reached DR1, DR2 and most of MM2 and the questions no longer needed the agent to discover how each system moves events
(the goal of the set, as in `tasks-multi` M3 and M4). Now a prompt says what the code does: which business events a module or
context announces or records, and which modules or contexts have code that runs when they occur. The truth is unchanged (the
expected lists were byte-identical to the first draft at that point; MM2 later gained 17 read-model projector lines after review, see the MM2 row below); only the wording moved, and `selftest` fails if a prompt contains a
mechanism word (`AddDomainEvent`, `INotificationHandler`, `EventHandler`, `SagaEventHandler`, `EventSourcingHandler`, `MediatR`,
`IntegrationEvent`, `IEventsBus`, `Publish`, `Subscribe`, `apply(`, `@`, `Axon`, ...) or spells a CamelCase class of three words
or more, or contains, case-insensitively, `saga`, `handler`, `projector`, `inotification`, `domainevent` or `ordersaga` (the words the README discloses stay allowed: notification, aggregate, read model). The answer verbs are behavioural too (`record`/`react`, `produce`/`react`); `check` reads `raise`, `record`, `produce`
and `announce` as `publish` and `react` as `handle`, which is the form of the frozen expected lines. Plain words stay
greppable ("event", "notification"): a result where an arm A agent still finds the answer quickly is read
with that in mind.

| task | system | answer | expected lines | success |
| :-- | :-- | :-- | --: | :-- |
| MM1 | mmddd | `AnnouncingModule EventClassName ReactingModule`: events one module announces to the others and a different module reacts to (integration events published on the bus, subscribed and handled) | 8 | exact set |
| MM2 | mmddd | `EventClassName record Module` (events the module's aggregates record, `AddDomainEvent`) and `EventClassName react Module` (classes with a notification handler, `INotificationHandler<T>`, and the domain events a read-model projector's `When(X)` methods receive, `Payments` only) | 99 (56 raise, 43 handle) | F1 >= 0.95 |
| DR1 | drestaurant | `ProducerRepository EventClassName ReactorRepository`: events produced in one repository and reacted to in a different one (the application repository counts as a reactor) | 21 | exact set |
| DR2 | drestaurant | `EventClassName produce Repository` / `EventClassName react Repository` for every event class produced or reacted to somewhere | 52 (22 publish, 30 handle) | F1 >= 0.95 |

`check` normalises case, bullets, backticks, `./` and trailing `/`, and reads `raise` as `publish`; precision, recall and F1
are over the set of lines. The threshold is `F1_THRESHOLD = 0.95` (ticket 82; it was 0.9, the proposal's figure, fixed before any run). Reason, from the pilot: an arm F answer for MM2 that missed exactly the 17 `Payments` projector lines (precision 1.0, recall 0.828, F1 0.906) passed at 0.9 and fails at 0.95, so an answer that skips a whole family of lines no longer counts as a success. The tool alone (below) sits at F1 0.900 on MM2, so it does not pass MM2 by itself either: the agent has to find the projectors by reading.

Edge cases the prompts state by behaviour, so that one reading is possible: MM1 counts a module as reacting only if it both
registered its interest in the message and has code that runs on arrival (so `Payments` subscribing to
`MeetingGroupProposalAcceptedIntegrationEvent` without a handler, and `UserAccess` subscribing to `MemberCreatedIntegrationEvent`,
which nobody sends, are not lines); DR counts a process that coordinates contexts (saga) and a read-model updater as reactions
and not an aggregate rebuilding its own state from its past events (`@EventSourcingHandler`), tests excluded; events nobody publishes (`CustomerOrderRejectedEvent`, `RestaurantOrderRejectedEvent`, handled by
`OrderSaga` only) appear in DR2 as a `handle` line with no `publish` line.

### Sizes against the proposal

| task | proposal | here | note |
| :-- | :-- | :-- | :-- |
| MM1 | about 10-15 lines | 8 | the system declares 7 integration events, publishes 6, and 3 modules consume them across modules; no more exist |
| MM2 | about 60 lines | 99 | the proposal's "events and handling modules" (26 handle lines) was far below 60, so the raise side (56 lines) was added to keep the inventory at that order; 17 projector handle lines were added after review (below) |
| DR1 | not sized | 21 | 5 lines to `drestaurant-order` (saga) and 16 to the application repository |
| DR2 | about 100 lines | 52 | the system has 24 event classes in play (22 published, 30 handling pairs); the proposal's figure is about twice as large and is not reachable without counting the other application variants or `@EventSourcingHandler` |

Production sites behind the answers (regex truth, `scripts/bench/eda/truth/`): MM 102 (11 publish, 58 raise, 33 notification);
DR 249 over all application variants, of which 124 in the 7 split repositories (libs plus `drestaurant-microservices-rest`; the other six application variants repeat the same handlers and are not in the workspace).

## What an agent has to read (estimate, not measured by an agent)

Files that carry evidence, against production source files of the system: MM1 20 of 855 (`Publish(new` sites, `EventsBusStartup`
of each module, integration event handlers); MM2 68 of 855 (every `AddDomainEvent` aggregate, every notification handler and the 5 `Payments` read-model projectors); DR1
and DR2 16 of 79 (8 aggregate and command-handler files, `OrderSaga.kt`, `CourierOrderSaga.kt`, 6 read-model handler files of the
application). Once the mechanism is known (`apply(`, `@EventHandler`, `@SagaEventHandler` for DR) a `grep` reaches the 16 DR files at once, and
the prompts no longer name it, so the agent has to discover it first; DR1 and DR2 stay the smaller pair (the information is spread
over 7 repositories but is one annotation away); MM1 needs the bus
(`Publish`, `Subscribe...`) and the handler generic together, MM2 needs the 63 files and variables resolved
(`AddDomainEvent(@event)` or a named variable at all 18 Payments sites).

## Free check of the tool (this branch, not a gate)

`tool_check.py` runs `analyze_impact` (depth 1, one call per event class named in an answer, `run --standalone`, isolated HOME)
on the split workspace and scores what a reader copying the rows would answer, with the task's own `verdict`. Binary
`mesh-mcp 8.0.1` built from `origin/p9/base` aa3b497528, 2026-12-03 (**without** the then-open #200, #201 and #202; re-measure on the
branch binary the paid run will use):

| task | expected | found by the tool alone | tool lines not expected | F1 | note |
| :-- | --: | --: | --: | --: | :-- |
| MM1 | 8 | 0 (consumer side: 8 of 8) | 0 | n/a | no producer edge on the MM workspace (0 `Produces`, 30 `Consumes`), so every row says "No producer statically resolved"; see the split effect below |
| MM2 | 82 | 26 | 0 | 0.481 | all 26 handle lines; none of the 56 raise lines (no `Produces` edge, same cause); measured before the 17 projector lines were added |
| DR1 | 21 | 21 | 0 | exact set reached | 17 queries; every publisher (`apply`) and handler is listed with its repository |
| DR2 | 52 | 52 | 15 | 0.874 | recall 1.0, precision 0.776: the 15 extra lines are `@EventSourcingHandler` rows (an aggregate replaying its own events) that the tool lists as consumers in the publisher's repository |

Re-run after the 17 projector lines were added, binary `mesh-mcp 8.0.1` of the #81 branch (`mesh-mcp-p9-81-85b3808`; the
`5e7c7d5` build named in the review no longer exists): MM1 0 of 8 (consumer side 8 of 8), **MM2 81 of 99, precision 1.0, recall
0.818, F1 0.900** (the same 81 lines it found before, 81 of the then 82; none of the 17 projector lines, whose `When(X)` receivers the
tool does not list; F1 sat exactly on the old threshold 0.9 and passed by equality; at 0.95 the tool alone fails MM2), DR1 21 of 21, DR2 F1 0.874.

**Split effect on MM (measured, cause confirmed on one repository).** The same binary on the unsplit monorepo has 58 `Produces` and
30 `Consumes` edges; on the split workspace 0 and 30. The `AddDomainEvent(new E(..))` convention is read only when the project
shows MediatR through a package manifest, and the manifest (`src/Directory.Packages.props`) is not in any split repository (it is
not under `src/Modules/<X>`): copying that one file into a scratch copy of `Meetings` brings 32 `Produces` back, with no other
change. Not a defect of the tasks and left as is (a real polyrepo would carry its own manifest; the split here keeps the upstream
directories unchanged); it is why MM1 and MM2 read as a loss for the tool on this workspace. The loss is not cross-repository class
matching: `Meetings` alone also gives 0 `Produces`. Separately, MM1's publish side is not read even on the monorepo: none of its 58 `Produces` edges names an integration event
(`_eventsBus.Publish(new X(..))` goes through `IEventsBus`, not MediatR), so MM1 would stay at 0 of 8 for the tool alone with the manifest present.

These figures give the event class names as queries; finding which classes exist is a first step the tool does not do for
the reader (the DR graph has 96 event-stream nodes, commands included). The tasks were not changed after this run and the
expected answers were frozen before it (`git log` of this directory): the check is information, not tuning.

Expectations for the paid run, measured with the binary `mesh-mcp-4e9da39` (`origin/p9/base` 4e9da39, free `tool_check.py`, 2026-12-03):
MM1 0 of 8 (consumer side 8 of 8), MM2 81 of 99 (precision 1.0, recall 0.818, F1 0.900, fails the 0.95 threshold), DR1 21 of 21 (passes),
DR2 52 of 52 with 15 extra lines (precision 0.776, F1 0.874, fails). Read for arm T (no Grep, Glob or Bash): rows alone give a pass
on DR1 only; MM1, MM2 and DR2 need the agent to read the files a row names (MM2: the 17 projector lines, DR2: drop the
`@EventSourcingHandler` rows). A T failure on those three is a tool limit, not a protocol fault; a T success is the tool plus Read.

## Second pass

`second_pass.py` re-derives all four answers from the split workspace without the regex truth files or the first-pass lists
(own regexes over every non-test file, class-centered) and compares them with `tasks.py`: 0 missing and 0 extra on all four tasks
(MM1 8/8, MM2 99/99, DR1 21/21, DR2 52/52). On top of that, 25 items drawn at random (seed 80: 4 MM1, 8 MM2, 5 DR1, 8 DR2, covering 18 distinct event classes)
were read by hand in the source with `grep -n` and the code around each hit: 25 agree, 0 disagreement (the draw predates the 17 projector lines, which
were read in the 5 projector sources and are listed with file:line in `DERIVATION.md`). Both passes share
the same definitions (handler, publish, test exclusion), so a wrong definition would be wrong in both; the README of
`tasks-multi` has the same limit.

## Limits

- **Not held out**: both systems are in the event benchmark corpus (`scripts/bench/eda/corpus.json`), and mesh-mcp extraction
  was measured and fixed against them (monorepo recall 86 % for MM, 100 % for DR); a win of F is not evidence for unseen code.
- A split is not a natively polyrepo system (MM is a monolith, the DR libraries build as one Maven reactor); the question is
  whether an agent follows events across repositories, not polyrepo build tooling.
- Both are public GitHub projects the model may know (less than eShop, which `tasks-multi` already used).
- DR is small (79 production files, 16 with evidence) and, once the annotations are known, grep-friendly; MM1 has 8 lines, so an
  exact set is a small target.
- Wording I could not make fully unambiguous without naming a mechanism (the truth was not changed to fit):
  (1) DR "reacts to" covers a coordinating process and a read-model updater but not an aggregate rebuilding its own state; the
  prompt says so in words, an agent may still count the rebuilding methods and add same-repository lines to DR2.
  (2) MM2 (b) asks for "the class the reacting code is written to receive", which for most MM handlers is a notification class
  that wraps a domain event, not the domain event itself; an agent may answer with the wrapped event.
  (3) MM2 (a) "record when their state changes": `MeetingFeePayment.Expire()` records the `Paid` event class (a quirk of the
  code, `DERIVATION.md`), so an agent reasoning from the method name would write a class that does not exist.
  (4) DR "repository" is the unit, so the four services of `drestaurant-microservices-rest` are one reactor; stated, not tested.
  (5) MM2 counts a read-model projector (`Payments` only: `When(X)` methods of the five `*Projector` classes) as a reaction and not an aggregate's own `When(X)` state rebuild, as DR does; the prompt says so by behaviour ("an updater of a read model" counts, "rebuilds the recording object's own state" does not), an agent may still list the aggregate rebuilds and lose precision.
  (6) The verbs `record`/`produce`/`react` are accepted aliases of the frozen ones; an agent writing `handle` or `publish` also passes.
- Three repetitions per arm are an indication. The inventories are scored by F1 with a fixed threshold, not by exact equality.
- The checker is outside the workspace but readable; check each row's `outside_paths` and the transcripts before trusting a
  success. `ANSWER.txt` lives at the system directory (`WS/mmddd` or `WS/drestaurant`), which `run.py` refuses if it exists.

## Cost bounds

`--max-budget-usd` is a cap per run, not per matrix. Arms are A (no tool), F (MeshMCP loaded, prompt names it) and T (as F, with
Grep, Glob and Bash removed). Full matrix: 4 tasks x 3 arms x 3 repetitions = 36 runs at `--max-budget-usd 1.0` = cap **36 USD**;
the pilot (MM2, arms A and F) observed 0.18 USD per run, so the expected cost is about **7 USD** (36 x 0.18 = 6.5). The user's
approved envelope is **25 USD**, which the cap alone exceeds: slice the run or reduce it, for example `--reps 2` = 24 runs (cap
24 USD, expected about 4.5 USD), or one task at a time; `run.py` resumes and prints the upper bound (`runs x cap`) before it
starts. A T run may cost more than F (reading files one by one): watch the first rows. Pilot rows (2 runs) are in
`~/bench-results/multi2/results.jsonl`; they predate `verdict` and `disallowed_tools` in the row.

## Run

```bash
python3 -I test_tasks.py && python3 tasks.py selftest
python3 tasks.py prepare ~/bench-ws/multi2/ws              # refuses existing directories
python3 -I second_pass.py ~/bench-ws/multi2/ws             # 0 missing, 0 extra
python3 -I tool_check.py --binary PATH/mesh-mcp --workspace ~/bench-ws/multi2/ws
mkdir -p ~/bench-results/multi2                            # outside the workspace's parent (run.py refuses it there)
# full matrix: 36 runs x 1.0 = cap 36 USD, expected about 7 USD; the approved envelope is 25 USD, so slice it or use --reps 2 (see Cost bounds)
# DRY RUN only (no --execute); a paid run needs the user's approval and MESH_AB_APPROVED_RUNS=<N>
python3 ../run.py --tasks ~/bench-ws/multi2/ws/tasks.json --arms A F T --reps 3 --results ~/bench-results/multi2/results.jsonl \
  --exclude-claude-md "$HOME/.claude/**" --mesh-binary PATH/mesh-mcp --mesh-config UNUSED_EACH_TASK_HAS_ITS_OWN --model MODEL \
  --max-budget-usd 1.0 --reset-worktree --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp
```
