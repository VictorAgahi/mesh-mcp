# Sprint 5 (started 2026-12-02)

**Goal.** An agent run by `scripts/bench/agent-ab/run.py` no longer depends on the operator's shell profile, and the
agent under test can no longer reach the results file: the precondition of any level 3 A/B (backlog 13).

**In scope.**
- Backlog 13 (ticket 66, `scripts/bench/agent-ab/`): the child `claude` gets `CLAUDE_CODE_SHELL=<bash>` (the CLI sources
  `~/.zshrc` from the home directory, so an empty `ZDOTDIR` would not help; a temporary `HOME` breaks the keychain login);
  a shell probe and a results guard stop `--execute` (exit 3, nothing spent) when the profile still leaks or the results
  path sits inside a task repository or its parent.

**Out of scope.** Rewriting tasks: backlog 14, a task without the class name, is the next lever (user decision
2026-12-02), as its own ticket after this one, with its pilot cost confirmed by the user before any spend. Extraction fixes
(backlog 8, 9; measure first), backlog 15, the pending decisions (backlog 2, R8), `main`, tags, release 1.0.0, any paid run.

**Done when.**
- Ticket 66: tests with a fake `claude` show the child gets a bash `CLAUDE_CODE_SHELL`; with a fixture profile holding
  `alias cd=z` and extended globbing, the probe sees the builtin `cd` and a literal unmatched glob (zsh as negative
  control); a results path inside a repository or its parent (also through `/tmp` vs `/private/tmp`) makes `--execute`
  exit 3 without calling `claude`; a failing probe does too; the dry run on `tasks-multi` prints the results path and
  `shell probe: ok` on macOS.
- `python3 -I scripts/bench/agent-ab/test_run.py`, `run.py --selftest`, `python3 -I scripts/dev/drift.py .` clean;
  Linux CI green; independent review passed. No product change: `make verify`, sizes and recall are not needed.
- Residual written in the PR: the probe copies the CLI's own shell start (2.1.334); the first approved level 3
  transcripts must show 0 `command not found: z` and 0 `no matches found`.

**Watch out.** No `cd` in any shell: absolute paths, `git -C`, `make -C`. Never write in the main checkout. Never run
the real `claude` in tests. `/bin/bash` on macOS is 3.2: tool counts may shift against the zsh pilot.

**Usage budget.** Standing autonomy (2026-12-02). 1 implementer, one independent reviewer per PR. No paid spend.

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report
lists every issue met.
