# Sprint 2 (started 2026-12-02)

**Goal.** The default `trace_flow` answer is short enough to read in one go, and says every cut.

**In scope.** Backlog item 4 (compact `trace_flow`: distinct step sequences, file table, one proof line per step, limits
stated), in `docs/dev/areas/contracts-graph-flow.md` and `docs/dev/areas/mcp-tools-output.md`. One writer, one worktree
(`p9-57`). In parallel and independent: precision L18/L19 (`p9-54`), flaky `meshd` test and `platforms.yml` (`p9-55`).

**Out of scope.** A new tool, new readers, the consume-site line (backlog 2), any paid agent run.

**Done when.**
- The default page is <= 5000 B on the multi-repository query set; every cut is announced; no golden step is lost.
- `make verify`: two identical runs, tp >= 352, fp <= 1, fn <= 14, chains >= 36/40.
- `response_sizes.py`: total <= 70955 B, median <= 1702, max <= 3834.
- `compare.py --baseline results/truth2-90 --fail-on-loss`: no site lost.
- `make affected`, `make lint`, `drift.py` clean; Linux CI green; independent review passed.

**Watch out.** `score_events.py` parses the `trace_flow` text; `diff_mesh` and `visualize_mesh` use the same engine.

**Usage budget.** Standing autonomy from the user (2026-12-02); at most 3 parallel writers.

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report lists every issue met.
