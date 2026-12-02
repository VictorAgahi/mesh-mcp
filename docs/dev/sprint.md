# Sprint 3 (started 2026-12-02)

**Goal.** Two frozen multi-repository agent tasks with a truth established without MeshMCP exist, and the product
instructions are rewritten around "what does X trigger, who reacts", so the level 2 pilot can run once the user approves it.

**In scope.**
- Backlog 6 (ticket 60): a new task set, directory tasks-multi beside `tasks-9.0` (which stays frozen), at least 2
  tasks (exactly 2 enter the level 2 pilot) whose answer spans several git repositories of one workspace. Public sources only (this repository is public):
  a public system with one repository per service, or a public monorepo split into one repository per service, said
  in the task set's limits together with how each split repository's commit traces back to the upstream commit. Truth by reading and grepping the sources at pinned commits: no MeshMCP tool or binary, no
  `scan_truth`, no golden or benchmark output (the scanner was corrected after reading MeshMCP output). The reviewer
  re-derives the truth blind. `run.py` learns the smallest change that runs one task over a workspace of several repos
  (working directory, reset and commit check per repository, where arm C writes its `CLAUDE.md`, which roots the
  mesh config indexes), covered in `test_run.py`.
- Backlog 7 (ticket 61): the server instructions, the routing text `init --write-ide-config` writes, and the tool
  descriptions lead with the question an agent asks ("what does X trigger, who reacts") instead of tool names; every
  claim stays true (vision rule 1). In `docs/dev/areas/mcp-tools-output.md`.
- Why 6 and 7 before backlog 3 and 4: they unblock level 2, level 3 and R9, which nothing else can; 3 and 4 stay
  next in rank for sprint 4.
- Optional, after 6 and 7 are merged, one of backlog 8 or 9 (never both at once: both touch extraction,
  `SCHEMA_VERSION` and the references).

**Out of scope.** Any paid agent run (level 2 and level 3 need the user's approval), the pending decisions (backlog 2
consume-site line, R8 section, `p9/49-ask-mesh`, old worktrees and stash), `main`, tags, release 1.0.0, a new tool.

**Done when.**
- Ticket 60: at least 2 tasks frozen with pinned commits per repository and exact expected sets; `tasks.py selftest`
  and `test_run.py` pass; the blind re-derivation by the reviewer gives the same sets; a `run.py` dry run over the
  task set prints 6 runs (the 2 pilot tasks, 3 repetitions, arm C) and calls nothing; a test shows arm C's
  `CLAUDE.md` location and the mesh roots for a multi-repository workspace.
- Ticket 61: a test pins that the server instructions and the routing text open with the question; the reviewer checks
  each claim of the new texts against the code or a tool output; the dry run with `--arms C --routing-file <text that
  init --write-ide-config writes now>` exits 0; the request
  for approval (6 runs, about 0.6 $) written in the end-of-sprint report, not run.
- Every PR: `make affected`, `make lint`, `make fmt`, `python3 -I scripts/dev/drift.py .` clean; Linux CI green;
  independent review passed.
- Any extraction change (optional item): `make verify` two identical runs, tp >= 352, fp <= 1, fn <= 14,
  chains >= 36/40 (hash `16f39f5ca40f` before the change); `response_sizes.py` total <= 66467 B, median <= 1636,
  max <= 3118 (sprint 2 binary); `compare.py --baseline results/truth2-90 --fail-on-loss` loses nothing beyond the 3 known removed false sites
  (`stock@made.com`, `applicationreadyevent` OtterJet, `applicationstartedevent` spring-petclinic).

**Watch out.** No `cd` in any shell (an alias breaks agent shells): absolute paths, `git -C`, `make -C`. Never write
in the main checkout. Known flaky under heavy load: `diff_mesh thousands_of_topics_and_a_cycle_stay_bounded`,
`idle::with_views_the_daemon_stops_with_its_last_view` (re-run once before blaming a change).

**Usage budget.** Standing autonomy from the user (2026-12-02). At most 3 parallel writers, one worktree each: 2
implementers (60, 61) in parallel, the optional item after them; one independent reviewer per PR; no planner (the lead
writes the briefs). No paid campaign: 0 $ of agent A/B spend.

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report
lists every issue met.
