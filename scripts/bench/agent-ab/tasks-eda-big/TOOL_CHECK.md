# Tool-alone check (protocol step 3), published before any paid run

Run 2026-12-03 with the frozen binary `~/bench-big/mesh-mcp-29271d5` on `~/bench-big/ws-eda` (3 roots), from a copy of the warm
cache. Index: cold 8.9 s, warm start 3.0 s, peak RSS 425 MB (`warm.py --again` under `/usr/bin/time -l`).
`tool_check.py` makes the calls an agent on the tool would start with: `analyze_impact` (depth 5, limit 200) and `trace_flow`
(reverse for "who emits", forward for "what follows") on the task's event, queue, route or function, then a second wave on the
names a T agent would try next (hook method, handler function, queue names, event classes; list in the script). 52 calls.
Measure: MENTION RECALL, the share of expected rows whose identifying name appears anywhere in the combined output (generous
upper bound: a mention is not an answer). No task, prompt or expected answer was changed after this run.

| task | expected rows | mentioned | mention recall | output (chars) |
| :-- | --: | --: | --: | --: |
| E1 saleor, entry points of `ORDER_UPDATED` | 37 | 1 | 0.027 | 8,192 |
| E2 saleor, entry points of `ORDER_FULLY_PAID` | 17 | 1 | 0.059 | 5,165 |
| E3 saleor, entry points of `PRODUCT_VARIANT_OUT_OF_STOCK` | 24 | 2 | 0.083 | 6,036 |
| E4 saleor, what `handle_fully_paid_order` sets off | 18 | 1 | 0.056 | 6,849 |
| E5 novu, `POST /v1/events/trigger` to delivery | 23 | 8 | 0.348 | 6,138 |
| E6 vendure, feeders of `update-search-index` | 26 | 0 | 0.0 | 7,835 |

What the tool sees (outputs kept in `~/bench-results/eda/tool-check/E*.md`):
- saleor: no webhook event is a topic for the tool. The plugin manager (`manager.<hook>` dispatched by `getattr` to
  `WebhookPlugin`, then `trigger_webhooks_async`) is not modelled. `ORDER_UPDATED` matches only as a Celery-task-shaped
  heuristic (`send_order_updated`, `delete_expired_orders_task`) and chains end in migrations; `ORDER_FULLY_PAID` and
  `PRODUCT_VARIANT_OUT_OF_STOCK` match nothing.
- novu: the route `POST /v1/events/trigger` is not an entry (controller route not resolved); BullMQ queues named through
  `JobTopicNameEnum` and `super(...)` give partial hits (8 names of 23).
- vendure: `EventBus.publish(new XEvent(...))` / `ofType(XEvent)` and the `update-search-index` job queue are not modelled.

Reading for the run: on these systems the event tools give arm T almost nothing; T can still walk the code with `smart_search`
and `find_dependents` (symbol usages) without a shell, so the pilot measures that. This is a result, not a reason to change
the tool before the run (anti-overfit rule).

## Erratum 2026-12-03: E5 is 0, not 0.348

All 8 E5 mentions above came from the tool repeating the queried name: E5's row names end in the queue name
(`trigger-handler`, `standard`, `ws_socket_queue`, ...), and the check queried those names, so they appear in the tool's own
`## Impact Matrix for` / `## Flow trace for` headings and `No entry matched` lines (outputs kept in
`~/bench-results/eda/tool-check/E5.md`). `tool_check.py` now drops those lines before matching. Re-scored with
`tool_check.py --rescore ~/bench-results/eda/tool-check` (same outputs, no new run): E1 0.027, E2 0.059, E3 0.083, E4 0.056
unchanged, **E5 0.0**, E6 0.0. One remaining mention is borderline: E4 `event order_fully_paid` is found as the handler the
second-wave query `order_fully_paid` named.

## Strict recall and noise (2026-12-03), and the pass criterion for the config-language tickets

`tool_check.py` now also reports STRICT recall (expected rows whose identifying name is one of the task's queried targets are
left out of both sides; E4 loses 1 row, E5 8) and RESULT LINES PER MENTION (table, numbered and bulleted lines of the output
divided by the mentions: an over-approximated graph mentions more by printing more). Re-score of the 2026-12-03 runs, binary
5f1556c, same saved outputs:

| task | rows (kinds) | control strict | agent-init strict | lines per mention (ctrl / init) |
| :-- | :-- | --: | --: | --: |
| E1 | 37 (31 graphql, 6 task) | 0.027 | 0.027 | 27 / 39 |
| E2 | 17 (13 graphql, 4 task) | 0.059 | 0.059 | 7 / 7 |
| E3 | 24 (20 graphql, 4 task) | 0.083 | 0.083 | 8 / 11 |
| E4 | 18 (12 event, 3 notify, 3 task); strict 17 | 0.0 | 0.0 | - |
| E5 | 23 (11 step, 4 worker, 4 queue, 4 producer); strict 15 | 0.0 | 0.0 | - |
| E6 | 26 (service methods) | 0.0 | 0.385 | - / 11.1 |

Pass criterion, written before the code of the tickets it judges (patterns `topic` constant, `[[engines.calls.dispatch]]`,
`[[engines.calls.mark]]`):
- Protocol: a frozen binary from the final p9/base; the control (starting config) re-run with that binary; a blind init agent
  that knows only `agent-guide` (whose examples name none of saleor, novu, vendure or their identifiers), never the tasks,
  expected rows or truth, run through a wrapper that fixes HOME and --config. These three systems informed the design of the
  constructs, so the result is IN-SAMPLE and is reported as such.
- Pass: strict recall >= 0.5 on E4 and E6, >= 0.5 on the graphql+task rows of E1-E3 once entry marking exists (before it,
  the ceiling is the task rows: 6/37, 4/17, 4/24), and > 0 on E5; lines per mention at most 2x the control's (or <= 30 where the
  control has none); the share of rows reached only through config-declared edges is reported.

## Amendment 2026-12-04 (post hoc, in-sample): follow pages; noise without the T89 section

Made AFTER seeing run 2's misses, so it is post hoc. Two changes to `tool_check.py`:
1. Every call follows the tool's own "More hops: repeat the same call with `offset: N`" hint, as an agent would, up to 20 pages.
   All 16 missing E6 rows of run 2 were BOUND in the graph (producers in asset/stock-movement/tax-rate/product(-variant)
   services, consumers in the search plugin); they were on pages 2+ of `trace_flow`, which the check never read.
2. "Result lines per mention" leaves out the "Message-like calls the graph did not bind" blocks (T89 answer text, not results):
   with them the control's E1 figure had drifted from 27 to 52.
The control was re-run with the same binary under the amendment. No task, query list (`CALLS`/`ALT`) or expected row changed.

Run 2, binary 63f9669 (p9/base after T90, T92 `topic`, T93 dispatch, guide leak fix), blind init agent from the starting config,
results in `~/bench-results/eda/tool-check-63f9669-paged/`:

| task | control strict | init2 strict | init2 lines per mention | pre-registered verdict |
| :-- | --: | --: | --: | :-- |
| E1 | 0.027 | 0.027 | 36 | fail (task-row ceiling 6/37 until entry marking) |
| E2 | 0.059 | 0.059 | 7 | fail |
| E3 | 0.083 | 0.083 | 11 | fail |
| E4 | 0.0 | 0.0 | 21 | fail (the agent wrote no dispatch rule) |
| E5 | 0.0 | 0.0 | 6 | fail |
| E6 | 0.0 | **0.923** (24/26) | 67.1 | recall passes; noise FAILS the <= 30 bound (41 pages, 1,610 result lines, 224 KB read) |

Reading: the config language now lets a blind agent bind vendure's EventBus chain end to end, but reaching the answer costs
41 pages of trace_flow. Saleor and novu did not move: the agent spent its budget on coverage (13 runs, 694 ignores) and wrote no
dispatch rule; saleor's mutations are not entries (T94). In-sample result: these systems informed the constructs.

## Run 3 (2026-12-04): chain-only blind pass on top of run 2's config, binary d669d27

Binary d669d27 = p9/base after T94 (`[[engines.calls.mark]]`). Control and run 2's config re-run with it give exactly the run 2
numbers (no-rule invariance). A second Sonnet session started from run 2's `eda.toml` with a fresh budget and added 7 dispatch
rules, 9 mark rules and 2 patterns (about 85 trace_flow calls); event coverage unchanged (95.9 %, raw 45.1 %). Two sessions in
total: run 2 (coverage) + run 3 (chains). Results in `~/bench-results/eda/tool-check-d669d27/`, amended harness (pages followed);
the two briefs and both configs are archived in its `inputs/`.

Deviation from the protocol above ("knows only `agent-guide`"): run 3's brief was written by the orchestrator after reading the
expected rows, and it named the kinds of break to look for: GraphQL mutations, CLI commands, workers and job processors as entry
points; calls on a local or parameter, `getattr` / registry dispatch, and "a worker step that publishes nothing". It named no
identifier, file or task of the three systems, but it narrowed the search: run 3 is therefore NOT a guide-only blind run.
Blindness checks: neither session's transcript contains a file path under `~/bench-truth-eda`, `~/bench-results`, the
tasks-eda-big directory or a MeshMCP checkout (count-only grep; the only checkout path is the auto-loaded project `CLAUDE.md`);
no new file appeared in the main checkout. Self-reported slips: run 3 ran one relative glob from the checkout directory that
resolved to `~/*/src` and returned only read errors. Each run is n = 1.

| task | control strict | run 3 strict | lines per mention (ctrl / run 3) | pre-registered verdict |
| :-- | --: | --: | --: | :-- |
| E1 | 0.027 | 0.027 (1/37) | 27 / 93 | fail: the queried name resolves to a Celery topic of the same name (the agent reports a mutation -> webhook hook chain; not reached from that name, not verified by an unscored call) |
| E2 | 0.059 | **0.588** (10/17) | 7 / 23.1 | recall passes; noise fails (> 2x control); declared-entry precision 9/25 = 0.36 |
| E3 | 0.083 | 0.333 (8/24) | 8 / 6.8 | fail (recall); declared-entry precision 6/6 |
| E4 | 0.0 | 0.118 (2/17) | 15 / 89.3 | fail |
| E5 | 0.0 | **0.667** (10/15) | - / 14.1 | PASS (recall > 0, noise <= 30) |
| E6 | 0.0 | **0.923** (24/26) | - / 67.1 | recall passes; noise fails |

Declared-entry precision (the pre-registered "share reached only through declared edges" in its measurable form here): distinct
names printed with `[declared entry:` in the run 3 outputs that are expected rows: E2 9 of 25 (0.36), E3 6 of 6; no declared
entries in E1, E4, E5, E6 outputs. Mention recall is unchanged with the T89 "unbound" blocks stripped (checked on all six).

Verdict: 1 of 6 tasks (E5) passes the full pre-registered bar; recall >= 0.5 on 3 of 6 (E2, E5, E6). E2's recall rests in part on
over-approximation: 16 of its 25 declared entries are not expected rows (table dispatch `call_order_event*` -> every `order_*`
hook). Three tasks exceed the noise bound (table dispatch, deep paged reverse traces). In-sample, n = 1, and run 3's brief narrowed
the search (see the deviation above); the agents never saw tasks, expected rows or truth.
Remaining gaps named by the agent: a method passed as a value (`call_event(manager.x, ...)`, ~242 saleor sites), `cls.x` /
`super()` dispatch, a callback table (`callbacks.onMessage`), `ofType(handler.event)` registries, an unmarked leaf is pruned
even when a dispatch targets it, display names shared by several classes (`Command`).

## Run 4 (2026-12-04): guide-only blind init after T95-T97, binary f0d0fae

Binary f0d0fae = p9/base after T95 (`[[engines.calls.dispatch]]` callee + arg form: the target is read from an argument at each
call site), T96 (`trace_flow` reverse prints a deduplicated "places" view by default when the hops need more than one page) and
T97 (a declared dispatch target that publishes nothing is kept as a leaf; guide: `+`, what cannot be declared; unread-file
wording). These designs were written after run 3's results: in-sample, post hoc for the noise bound.
- Control (starting config) with f0d0fae: E1-E6 strict recall and noise identical to the d669d27 control (no-rule invariance).
- Run 4: ONE Sonnet session from the STARTING config (not run 2's or run 3's), knowing only `mesh-mcp agent-guide`. Brief = run 2's
  brief plus "carry out all 8 steps of the guide; at most half the budget on steps 2-5 (coverage)" (run 2 spent all of it on
  coverage); it names no break kind, identifier, file or task (archived with the config in `~/bench-results/eda/tool-check-f0d0fae/
  inputs/`). Blindness: none of its 80 tool calls names a path under ~/bench-truth*, ~/bench-results, tasks-eda-big, another
  workspace or a MeshMCP checkout (checked on the tool inputs). It wrote 30 patterns, 24 ignore rules, 4 candidate rows,
  2 dispatch rules (1 callee + arg, 1 fan-out), 5 entry marks; 11 trace_flow calls; coverage 96.4 % after ignores, 44.1 % raw.
  n = 1.

| task | control strict | run 3 strict | run 4 strict | lines per mention (ctrl / run 3 / run 4) | declared-entry precision run 3 / run 4 | run 4 verdict |
| :-- | --: | --: | --: | :-- | :-- | :-- |
| E1 | 0.027 | 0.027 | 0.027 (1/37) | 27 / 93 / 39 | - / - | fail |
| E2 | 0.059 | 0.588 | **0.588** (10/17) | 7 / 23.1 / **2.6** | 9/25 / **9/9** | **PASS** |
| E3 | 0.083 | 0.333 | 0.417 (10/24) | 8 / 6.8 / 4.4 | 6/6 / 8/8 | fail (recall) |
| E4 | 0.0 | 0.118 | 0.176 (3/17) | 15 / 89.3 / 6.2 | - / - | fail |
| E5 | 0.0 | 0.667 | 0.0 (0/15) | - / 14.1 / n/a (0 strict hits) | - / - | fail |
| E6 | 0.0 | 0.923 | **0.923** (24/26) | - / 67.1 / **24.5** | - / - | **PASS** |

Verdict against the pre-registered bar: 2 of 6 pass (E2, E6), from a guide-only blind run (run 3: 1 of 6 with a hinted brief and
two sessions). E2's recall no longer rests on over-approximation: every declared entry printed is an expected row (the agent
declared `call_event(manager.x, ...)` with the argument form). E6 passes the noise bound because the reverse trace now prints each
place once (13 pages, 100 KB, against 41 pages, 224 KB; same 24 names). E5 drops back to 0 (its 15 strict rows are 4 workers and 11 step use cases): from the queues the chains now stop after 2 hops, at the consumer sites, where run 3's hinted session had declared the processor-to-use-case link (a `_this` alias) and reached 13- and 11-hop chains; run 4 did not find that link. The route query `POST /v1/events/trigger` matches no entry in run 3 and run 4 alike (the controller declares `events` + `/trigger` under URI versioning, `v` + default version 1, which the tool does not model), so it does not explain the drop. E1 is unchanged (the queried name resolves to a Celery topic of the same name). In-sample: these three systems
informed every construct; the out-of-sample check is the 4th system (immich; its truth and pass bar live outside the repo, in
`~/bench-truth-ood/immich/` with `PREREGISTRATION.md`, written before any mesh-mcp run on it).
Tool-side limit behind E2 (10/17) and E3 (10/24): every E2/E3 answer notes that 50 call sites of the argument rule name no target
in that argument (a variable or an expression, not a dotted constant), so their declared hops are missing.
Gaps the agent reported: a Celery task name differing from its function name (`@app.task(name=...)`), `cls.m()` dispatch,
topics held in a field or a variable, `ofType(handler.event)`, rules cannot be scoped by directory (`file_pattern` is a file-name
glob), and guide gaps (ignore rules also drop bound candidates; masked text in ignore regexes; TOML quoting of `['"]`).
