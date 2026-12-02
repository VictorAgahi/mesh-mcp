# Sprint 1 (done locally 2026-12-02 except the consume-site line; CI not run)

**Goal.** Every statement `trace_flow` makes about its own limits and sites is true.

**In scope.** Backlog items 1, 2, 3. One writer, one worktree, `docs/dev/areas/contracts-graph-flow.md` and
`docs/dev/areas/mcp-tools-output.md`.

**Out of scope.** Compact output (item 4), new readers, new tools, any paid agent run.

**Done when.**
- Each of the six defects is reproduced first, then has a test that failed before the fix (one not reproduced is reported as such).
- `make verify`: two identical runs, tp >= 352, fp <= 1, fn <= 14, chains >= 36/40.
- `response_sizes.py`: total <= 70955 B, median <= 1702, max <= 3834.
- `compare.py --baseline results/truth2-90 --fail-on-loss`: no site lost.
- `make affected`, `make lint`, `drift.py` clean; Linux CI green.

**Watch out.** `score_events.py` parses the `trace_flow` text; `diff_mesh` and `visualize_mesh` use the same engine.

**Usage budget.** To be set by the user (past tickets: 180k to 320k tokens each, review included).
