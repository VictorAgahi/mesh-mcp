# Sprint 5 (started 2026-12-02)

**Goal.** An agent run by `scripts/bench/agent-ab/run.py` no longer gets the operator's `cd` alias and zsh globbing,
and the results file can no longer sit where the agent under test can list it (inside a task repository or its parent):
the precondition of any level 3 A/B (backlog 13). The agent's Bash can still read any absolute path the operator can.

**In scope.**
- Backlog 13 (ticket 66, `scripts/bench/agent-ab/`): the child `claude` gets `CLAUDE_CODE_SHELL=<bash>`. Per the brief,
  read from the `claude` 2.1.334 binary (not run): the CLI sources `~/.zshrc` from the home directory, so an empty
  `ZDOTDIR` would not help, and a temporary `HOME` loses the keychain login. Bash still sources the operator's
  `~/.bashrc` and login files: a shell probe is the only guard for that, and it and a results guard stop `--execute`
  (exit 3, nothing spent) when the profile still leaks or the results path sits inside a task repository or its parent.

**Out of scope.** Rewriting tasks: backlog 14, a task without the class name, is the next lever (user decision
2026-12-02), as its own ticket after this one, with its pilot cost confirmed by the user before any spend. Moving the
child's `HOME`, removing `--exclude-claude-md`, the `success_cmd` environment, Rust and product code. Extraction fixes
(backlog 8, 9; measure first), backlog 15, the pending decisions (backlog 2, R8), `main`, tags, release 1.0.0, any paid
run.

**Done when.**
- Ticket 66: tests with a fake `claude` show the child gets a bash `CLAUDE_CODE_SHELL`; with a fixture profile holding
  `alias cd=z` and extended globbing, the probe sees the builtin `cd` and a literal unmatched glob (zsh as negative
  control where zsh exists; Linux CI skips that half); a results path inside a repository or its parent (also through
  `/tmp` vs `/private/tmp`) makes `--execute` exit 3 without calling `claude`, and a sibling directory outside the parent
  passes; a failing probe (`shopt -s failglob` in the fixture `~/.bashrc`) exits 3 too; the dry run on `tasks-multi`
  prints the results path and `shell probe: ok` on macOS.
- `python3 -I scripts/bench/agent-ab/test_run.py` (old tests plus at least 4 new), `run.py --selftest`,
  `python3 -I scripts/dev/drift.py .` clean; Linux CI green; independent review passed. No product change: `make verify`,
  sizes and recall are not needed.
- The PR lists the backlog candidates found by the brief: the child inherits `CLAUDECODE` and `CLAUDE_CODE_*` session
  variables when `run.py` starts from an agent session; the operator's `~/.claude` hooks, plugins and settings reach
  every arm.

**Residual, checked later.** The probe copies the CLI's own shell start (2.1.334) and the CLI facts above were read, not
run: the first approved level 3 transcripts must show 0 `command not found: z` and 0 `no matches found`.

**Watch out.** No `cd` in any shell: absolute paths, `git -C`, `make -C`. Never write in the main checkout. Never run
the real `claude` in tests. `/bin/bash` on macOS is 3.2: tool counts may shift against the zsh pilot.

**Usage budget.** Standing autonomy (2026-12-02). 1 implementer, one independent reviewer per PR. No paid spend.

**Merge rule.** The lead merges into `p9/base` once CI is green and the review has passed; one end-of-sprint report
lists every issue met.
