# Sprint 3 (started 2026-12-02)

**Goal.** Two frozen multi-repository agent tasks with a truth established without MeshMCP exist, and the product
instructions are rewritten around "what does X trigger, who reacts", so the level 2 pilot can run once the user approves it.

**In scope.**
- Backlog 6 (ticket 60): a new task set, directory tasks-multi beside `tasks-9.0` (which stays frozen), at least 2
  tasks whose answer spans several git repositories of one workspace. Public sources only (this repository is public):
  a public system with one repository per service, or a public monorepo split into one repository per service, said
  in the task set's limits. Truth by reading and grepping the sources at pinned commits: no MeshMCP tool or binary, no
  `scan_truth`, no golden or benchmark output (the scanner was corrected after reading MeshMCP output). The reviewer
  re-derives the truth blind. `run.py` learns the smallest change that runs one task over a workspace of several repos
  (working directory, reset and commit check per repository), covered in `test_run.py`.
- Backlog 7 (ticket 61): the server instructions, the routing text `init --write-ide-config` writes, and the tool
  descriptions lead with the question an agent asks ("what does X trigger, who reacts") instead of tool names; every
  claim stays true (vision rule 1). In `docs/dev/areas/mcp-tools-output.md`.
- Optional, after 6 and 7 are merged, one of backlog 8 or 9 (never both at once: both touch extraction,
  `SCHEMA_VERSION` and the references).

**Out of scope.** Any paid agent run (level 2 and level 3 need the user's approval), the pending decisions (backlog 2
consume-site line, R8 section, `p9/49-ask-mesh`, old worktrees and stash), `main`, tags, release 1.0.0, a new tool.

**Done when.**
- Ticket 60: at least 2 tasks frozen with pinned commits per repository and exact expected sets; `tasks.py selftest`
  and `test_run.py` pass; the blind re-derivation by the reviewer gives the same sets; a `run.py` dry run over the
  task set prints 6 runs (2 tasks, 3 repetitions, instructions arm) and calls nothing.
- Ticket 61: tests updated; the drift check clean; a level 2 dry run printed with the new routing text; the request
  for approval (6 runs, about 0.6 $) written in the end-of-sprint report, not run.
- Every PR: `make affected`, `make lint`, `make fmt`, `python3 -I scripts/dev/drift.py .` clean; Linux CI green;
  independent review passed.
- Any extraction change (optional item): `make verify` two identical runs, tp >= 352, fp <= 1, fn <= 14,
  chains >= 36/40 (hash `16f39f5ca40f` before the change); `response_sizes.py` total <= 66467 B, median <= 1636,
  max <= 3118 (sprint 2 binary); `compare.py --fail-on-loss` loses nothing beyond the 3 known removed false sites
  (`stock@made.com`, `applicationreadyevent` OtterJet, `applicationstartedevent` spring-petclinic).

**Watch out.** No `cd` in any shell (an alias breaks agent shells): absolute paths, `git -C`, `make -C`. Never write
in the main checkout. Known flaky under heavy load: `diff_mesh thousands_of_topics_and_a_cycle_stay_bounded`,
`idle::with_views_the_daemon_stops_with_its_last_view` (re-run once before blaming a change).

**Usage budget.** Standing autonomy from the user (2026-12-02). At most 3 parallel writers, one worktree each: 2
implementers (60, 61) in parallel, the optional item after them; one independent reviewer per PR; no planner (the lead
writes the briefs). No paid campaign: 0 $ of agent A/B spend.

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report
lists every issue met.
