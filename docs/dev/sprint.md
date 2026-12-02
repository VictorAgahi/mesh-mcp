# Sprint 4 (started 2026-12-02)

**Goal.** No answer of MeshMCP gives a configuration value from another application, and the long `trace_flow` pages
stop repeating lines already printed.

**In scope.**
- Backlog 3 (ticket 63, `docs/dev/areas/config-reload-cache.md`): reproduce first. If a `${...}` placeholder resolves to
  the value of every application instead of the site's own, resolve it from the configuration of the site's own
  application (nearest configuration up the tree, then the root), and say so when it cannot be told apart. The exact
  duplicate rows of L20 were not reproduced: re-check on `digital-restaurant`, fix only if reproduced.
- Backlog 4 (ticket 64, `docs/dev/areas/contracts-graph-flow.md` and `mcp-tools-output.md`): in the compact
  `trace_flow`, a same-file block whose members are all `already traced` no longer repeats the lines of an earlier block;
  a copy of a sequence says `already traced` where the engine does (the cut on the first hop of the topic).
- The two tickets run in parallel (different areas); the second to merge rebases on the first and re-measures.

**Out of scope.** Extraction fixes on eShop and go-coffeeshop before the level 3 A/B (user decision 2026-12-02:
measure first), backlog 8 and 9, the pending decisions (backlog 2, R8, `p9/49-ask-mesh`, old worktrees and stash),
`main`, tags, release 1.0.0, any paid run beyond the approved level 2 pilot.

**Done when.**
- Ticket 63: a test with two applications that set the same key to different values shows each site gets its own
  value (or an announced ambiguity, never the other's value); L20 reproduced and fixed, or recorded as not reproduced in
  `docs/eda-known-limits.md`.
- Ticket 64: the `digital-restaurant` 296-hop trace loses its repeated blocks (pages before and after in the PR, same
  hops reached); a test pins the `already traced` placement.
- Both: `make verify` two identical runs, tp >= 352, fp <= 1, fn <= 14, chains >= 36/40 (every delta of the hash
  `16f39f5ca40f` explained); `response_sizes.py` total <= 66467 B, median <= 1636, max <= 3118;
  `compare.py --baseline results/truth2-90 --fail-on-loss` loses nothing beyond the 3 known removed false sites;
  `make affected`, `make lint`, `make fmt`, `python3 -I scripts/dev/drift.py .` clean; Linux CI green; independent
  review passed.

**Watch out.** No `cd` in any shell: absolute paths, `git -C`, `make -C`. Never write in the main checkout. Known
flaky under heavy load: `diff_mesh thousands_of_topics_and_a_cycle_stay_bounded`,
`idle::with_views_the_daemon_stops_with_its_last_view`. `score_events.py` parses the `trace_flow` text.

**Usage budget.** Standing autonomy (2026-12-02). 2 implementers in parallel, one independent reviewer per PR, no
planner. Paid spend: only the approved level 2 pilot (6 runs, cap 6 $).

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report
lists every issue met.
