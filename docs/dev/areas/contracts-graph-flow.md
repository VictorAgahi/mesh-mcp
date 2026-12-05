# Area: contracts-graph-flow (contracts, event graph, trace_flow, anomalies, diff_mesh)

Code: `crates/mesh-core/src/contracts/**`, `crates/mesh-parsers/src/{graph,topology,flow_graph,flow_view,anomalies}.rs`, `asyncapi/**`, `crates/mesh-server/src/tools/{trace_flow,event_anomalies,diff_mesh,diff_mesh_events,export_asyncapi}.rs`.

## Key files (lines)
- `contracts/calls.rs` 2182 (call sites), `query.rs` 1660, `flow.rs` 1490 (`FlowIndex`), `broker.rs` 1232, `resolve.rs` 1051, `delta.rs` 1046, `reconcile.rs` 839, `anomalies.rs` 776.
- `parsers/src/graph.rs` 1399, `topology.rs` 1282, `flow_view.rs` 1245, `flow_graph.rs` 1002, `asyncapi/{diff,export}.rs` 1618 / 1371.
- `tools/diff_mesh.rs` 3406, `diff_mesh_events.rs` 1255, `trace_flow.rs` 215.

## Commands
- `make t CRATE=mesh-core TEST=lib FILTER=contracts`; `make t CRATE=mesh-server TEST=trace_flow` (also `unresolved_flow`, `event_anomalies`, `flow_graph`, `flow_view`, `asyncapi_export`, `impact_matrix`, `impact_row_brokers`).
- Whole area: `make affected`. Scorer: `make verify TARGET=<name> EXPECT=<sha12>`; scorer self-tests: `python3 -I scripts/golden/test_score_events.py`.
- Mutation (3-5): for example the broker join: `make mutate FILE=crates/mesh-core/src/contracts/flow.rs SED='s/!self.crosses_brokers/self.crosses_brokers/' CRATE=mesh-core TEST=lib FILTER=flow`.

## Invariants
- Brokers never join (`FlowIndex::crosses_brokers`); keep the broker qualifier on every row; unknown broker = heuristic.
- "Not statically resolved" is not absence; dynamic or placeholder topics go to an unresolved class.
- A cap (depth, fan_out, 20k sites, time budget) is counted and printed as "not compared / search incomplete", never as "0 cycles" or "no producer".
- Paging: at least one row per page, next offset from rows actually shown. Output <= 48 KB with sub-scope guidance.
- Key facts by RAW value, redact only at render; deterministic sorted output.

## Declared call dispatch (T93)
`[[engines.calls.dispatch]]` rules (`contracts/dispatch.rs`, compiled once; edges in `contracts/calls/declared.rs`) add `heuristic` / `ambiguous` call edges next to the resolved ones, metadata `declared: <reason> L<line>` (`L0`: no call site). They take part in file-level pruning, and a file holding `Local` call sites is never pruned (`holds_local_sites`, used by both branches of `derive_calls`; counted in `CallStats::local_files_kept`). Caps: 64 rules, 20,000 edges per rule (`dispatch_capped`, `dispatch_ignored`, said by `IndexHealth::dispatch_gap_note` in `trace_flow` and by `doctor`). A change to a rule is a Full reload. Test full build against delta with and without producers (`calls_dispatch_tests.rs`).

## Declared dispatch by argument (T95)
`callee` + `arg` + `to = "Class.{arg}"` (`Shape::CalleeArg`, `contracts/dispatch.rs`; edges in `calls/declared.rs`): the CALLER of each call site whose callee matches reaches `Class.<prefix><m><suffix>`, `m` from `CallFacts::call_args` (`CallArg(site, position, methods)`, the lowercased last segments of the dotted identifiers the extractor read, space-joined; empty = unreadable, counted in `CallStats::dispatch_arg_unresolved`, said by `IndexHealth::dispatch_gap_note` and `doctor`). The source text is never stored (a string literal argument cannot reach the cache). Hops are `heuristic` (`ambiguous` on homonym classes), line = the call site. A file holding `call_args` keeps its sites like one holding `Local` ones (`holds_local_sites`; `prune_call_sites` drops both together). Validation (`compile`): `callee` excludes `receiver`/`caller`, needs `arg` in 1..=16, `{arg}` exactly once in `to` and only with `arg`. Tests: `calls_dispatch_arg_tests.rs`, `crates/mesh-parsers/tests/dispatch_arg_calls.rs` (reverse trace, rule against table form).

## Declared dispatch targets are leaves (T97)
A callable that is the target of any declared edge (`declared.edges`, every form) is kept like a `sink` mark selected it (`derive_calls`: its file seeds the backward file walk, it joins the producers of the callable walk), so a hop the project wrote does not vanish because the target publishes nothing. It prints `[declared sink: <reason>, publishes nothing statically resolved]` only when nothing kept lies past it (otherwise it is an ordinary step) and when no explicit entry or sink mark names it. The derive runs with dispatch rules alone (`has_entry_and_producer`). Tests: `calls_dispatch_tests.rs` (`silent_hooks`).

## Declared entries and sinks (T94)
`[[engines.calls.mark]]` rules (`contracts/marks.rs`, matching in `contracts/calls/marks.rs`) make a callable an entry (starts a chain, like a consumer) or a sink (kept like a producer); first matching rule per role wins, an entry label wins over a sink label, `display` renames the callable (and is a `trace_flow` target). Their files join the file-level BFS starts; a mark counts only in a candidate file; with rules and call facts the derive always runs (`has_entry_and_producer`). Steps carry `FlowStep::mark`, printed `[declared entry|sink: <label>]`; canonical lines carry `mark ...` so the determinism gate covers them. Caps: 64 rules, 20,000 callables per rule (`mark_capped`, `mark_ignored`, said by `IndexHealth::mark_gap_note` in `trace_flow` and by `doctor`). A change to a rule is a Full reload. The `path` selector reads the root-relative path with `literal_separator` (`ContractGraph::set_call_marks` takes the roots); `extends` also seeds from the heritage text of a base defined outside the workspace; a declared step prints `declared` and caps its chain at `heuristic` (`FlowStep::strength`); marked callables obey the test filter. Tests: `calls_marks_tests.rs`, `truthful_zero.rs`.

## Traps seen here
- `diff_mesh` resolved vs inherited RPC callers and orphaned handlers (8.0.1): labels matter, test the decoys.
- Doc claims (tool counts, limits, paths) must match code: run `python3 -I scripts/dev/drift.py` after a tool change.
- Fixtures must be hand-written; never generate expected values from tool output.

## Fixtures
`tests/golden/events/*.expected.yaml` (ground truth, schema in `SCHEMA.md`), `crates/mesh-server/tests/*.rs` (inline workspaces), `examples/`.
