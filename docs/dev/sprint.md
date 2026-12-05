# Sprint 6 (started 2026-12-02)

**Goal.** An agent run by `scripts/bench/agent-ab/run.py` gets the same customisations whether the operator starts it from
a terminal or from inside a Claude Code session, and each row records what the child loaded (backlog 16): the last
precondition of any agent run, the backlog 14 pilot included.

**In scope.**
- Backlog 16 (ticket 67, `scripts/bench/agent-ab/`). Measured by the lead on the six level 2 pilot transcripts (kept under
  `~/.claude/projects/`, zero spend): the child, started from an agent session, saw only built-in skills and the project
  `CLAUDE.md`, never the operator's user `CLAUDE.md`, user skills or plugins. Inherited session variables may be what kept
  them out, so stripping the variables alone could add contamination: isolation comes from explicit CLI flags, chosen from
  the `claude` 2.1.334 binary (read, not run). `--safe-mode` (drops `CLAUDE.md` and MCP servers), `--restricted` (drops
  Bash) and `--bare` (no keychain login) are rejected. Rows gain `child_loaded` and `operator_leak` from the init event.

**Out of scope.** Backlog 14 (a task without the class name): next ticket, its pilot cost confirmed by the user before any
spend. Moving the child's `HOME`, Rust and product code, extraction fixes (backlog 8, 9), backlog 15, the pending decisions
(backlog 2, R8), `main`, tags, release 1.0.0, any paid run.

**Done when.**
- Ticket 67: the definition of done in its brief (stripped environment with an auth keep-list, isolation flags on arms A,
  B and C, arm C keeps its `CLAUDE.md` and `--settings`, `operator_leak` parsed from fixtures, dropped names printed without
  values); `python3 -I scripts/bench/agent-ab/test_run.py`, `run.py --selftest`, `python3 -I scripts/dev/drift.py .` clean;
  Linux CI green; independent review passed.

**Residual, checked later.** The flag effects are read from the binary: the first approved agent rows must all show
`operator_leak` false. Tool counts may shift against the pilot.

**Watch out.** No `cd` in any shell. Never write in the main checkout. Never start a real `claude` session in tests.

**Usage budget.** Standing autonomy (2026-12-02). 1 implementer, one independent reviewer per PR. No paid spend.

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report
lists every issue met.

**Closed 2026-12-02.** #188 framing, #189 ticket 67 (two review rounds: context-widening `--claude-arg` refused, agents recorded, leak kept on a cut-off stream line). The pilot was already isolated by hand-passed flags (`campaign.log`); those flags are now built in, and passing them again is refused. Leftovers in the backlog COULD list.
