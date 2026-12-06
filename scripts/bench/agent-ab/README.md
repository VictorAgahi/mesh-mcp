# Agent A/B runner

Headless `claude -p` A/B of an agent without (arm A) and with (arm B) MeshMCP, following the
protocol below. One JSON line per run
is appended to the results file, with tokens (input, output, cache read, cache write), tool calls
(all, MeshMCP), turns, API and wall time, cost and success.

Arms: A without MeshMCP, B with it, C = B plus the routing text as `CLAUDE.md`, T = F with the search tools removed (`--disallowedTools Grep,Glob,Bash,Agent`; Read and Write stay; the row lists `disallowed_tools`), F = B with one fixed sentence appended
to the prompt that names the MeshMCP tools (`FORCED` in `run.py`). F against A measures what the tool is worth once used,
apart from whether an agent chooses it (B, C); it says nothing about routing.

Arm H is arm A plus the task's `context` field put before the prompt (the verbatim output of one MeshMCP call made beforehand, as a coding hook would inject it): no server is loaded, the shell is as in A, the row records `context_chars`, and `run.py` refuses an H plan for a task without `context`.

Arm M is the memorisation control: no tool at all (`--tools ""`), no MCP server, the final message is
written to `ANSWER.txt` by the runner and scored by the task's `success_cmd`; a valid M row has `tool_calls == 0`. `--shell unrestricted`
(the default) gives arms A, B, C and F an unrestricted Bash (`--allowedTools Bash`, plus the mesh-mcp tools where the server is loaded; arm T keeps
Bash disallowed); `--shell default` is the pilot's behaviour. `--max-budget-usd` is capped at 6. `--probe-shell` is a one-turn paid check
(about 0.02 to 0.05 USD) that a child really runs `python3 -c` and a pipe. 

## Protocol

Question: on real tasks from a team's own repositories, does an agent with MeshMCP use fewer tokens and tool calls, take
less time and succeed as often as the same agent without it? Nothing is pre-filled or extrapolated: a value that could not
be measured is recorded as not measured.

- **Tasks.** At least 6 real tasks (tickets, bug fixes, "where is X used" investigations, cross-service changes). Each
  prompt and its success criterion are written and frozen before any run. Success is judged by a command that passes or
  fails (`success_cmd`), otherwise by a reviewer who does not know the condition (blind review). Partial success is failure.
- **Conditions.** A without MeshMCP, B with it (index warm, daemon running before the first measured run). Same model id,
  same frozen prompt, no wording that names MeshMCP tools (the F arm is the exception, and is reported as such).
- **Measures per run.** Tokens (input, output, cache read, cache write, kept separate), tool calls (all, MeshMCP), turns,
  wall and API time, cost, success, human interventions. Tokens come from the agent's own usage report, never from MeshMCP.
- **Repetitions and bias.** At least 3 runs per task and condition, every run reported (failed and aborted ones too),
  order alternated per task, a fresh session each run with no memory carried over, every run from the same commit with
  a clean tree. Cache-read tokens are recorded separately because the provider's prompt cache can make later runs cheaper
  regardless of condition; compare on total and on non-cached input tokens.
- **Reporting.** Per task: the median and the spread, not the mean alone. Say when n is small.

## Safety

A run spends real money. The default is a dry run (prints the plan, the example command and the
number of runs, calls nothing). A real run needs both `--execute` and
`MESH_AB_APPROVED_RUNS=<N>` with N at least the number of runs still to execute; otherwise the
script refuses (exit 3). `--execute` also requires `--max-budget-usd` (> 0, passed to every `claude`
run); a value of 0 or less is an argparse usage error (exit 2, intended). Agree the run count and budget before setting the variable.

Permission-bypassing `--claude-arg` values are refused (exit 3) unless
`MESH_AB_ALLOW_UNSAFE_CLAUDE_ARGS=1`: `--dangerously-skip-permissions`, `--permission-mode` other than
`default`/`plan`, `--allowedTools` naming `Bash`, and `--settings` (it can set
`permissions.defaultMode`). Flags that widen the child's context are refused the same way: `--setting-sources` (built in;
the runner sets it itself, do not pass it), `--plugin-dir`, `--agents`, `--system-prompt(-file)` and
`--append-system-prompt(-file)`. The runner's own `--permission-mode` is limited to
`default`, `acceptEdits` (the default) and `plan`.

## The child shell and the results file

- Every `claude` call gets `CLAUDE_CODE_SHELL=<bash>` (`shutil.which("bash")`), so the agent's Bash tool does not run under the
  operator's zsh profile (`alias cd=z` gave `command not found: z`; zsh's default NOMATCH gave `no matches found` on
  `--include=*.x`). Claude CLI 2.1.334 tries `CLAUDE_CODE_SHELL`, then `SHELL`, keeps a path containing bash or zsh, runs
  `<shell> -c -l` and sources `$HOME/.<bash|zsh>rc`; a temporary `HOME` is no alternative (the keychain lookup fails, exit 44).
  Limit: bash still sources the operator's `~/.bashrc` and login files, and on macOS `/bin/bash` is 3.2.
- A shell probe models that start (`bash -l -c 'source "$HOME/.bashrc"; shopt -s expand_aliases; type cd; echo --include=*.nomatch'`;
  the CLI's snapshot expands aliases, a plain non-interactive `type cd` would not show one) and needs `cd` to be the builtin
  and the glob to arrive literal. It is a model of the CLI, not the CLI: an alias on `cd` in `~/.bashrc`, `~/.bash_profile` or
  `~/.profile` fails it. The dry run prints `shell probe: ok` or `FAILED`; `--execute` exits 3 with nothing spent when it
  fails. Run the dry run before every paid campaign: it is the check of your own bash startup files.
- `--results` must be outside every task repository and outside its parent (for a workspace task: outside the directory that
  holds the workspace), in an existing directory, and not itself a directory; paths are compared with `samefile`, so `/tmp` and
  `/private/tmp`, symlinks and a case variant on a case-insensitive filesystem are one place. Otherwise the agent can list it.
  The dry run prints the resolved path; `--execute` exits 3 when refused. The audit DB follows it by suffix
  (`out.jsonl` -> `out.audit.db`).
- The campaign log is the operator's own redirect (`run.py` writes none): put it outside the workspace's parent too.
- Not covered: `success_cmd` runs in the operator's environment.

## The child's context

Every arm gets the same customisations whether `run.py` starts from a plain terminal or from inside a Claude Code session.

- **Environment.** `child_env()` drops `CLAUDECODE`, `CLAUDE_PID`, `CLAUDE_EFFORT`, `AI_AGENT`, `TRACEPARENT` and every
  `CLAUDE_CODE_*` variable except a named keep-list of auth, provider and TLS switches (`CLAUDE_CODE_OAUTH_TOKEN`,
  `CLAUDE_CODE_USE_BEDROCK` / `VERTEX` / `FOUNDRY` / `MANTLE` / `GATEWAY`, ..., see `KEEP_CLAUDE_CODE`), then sets
  `CLAUDE_CODE_SHELL`. The dry run prints the dropped names, never a value. The keep-list does not carry routing variables
  (`CLAUDE_CODE_API_BASE_URL`, `CLAUDE_CODE_*_PROXY*`, `CLAUDE_CODE_CUSTOM_OAUTH_URL`) nor the user-level `apiKeyHelper` (a user
  setting): an operator who needs them must say so before a campaign. `CLAUDE_CONFIG_DIR` and `ANTHROPIC_*` are not
  touched: a campaign must not set them to anything but the campaign's own choice.
- **Settings sources.** Every call passes `--setting-sources project,local`: the operator's `~/.claude/settings.json` (hooks,
  `enabledPlugins`, `model`, `effortLevel`, `env`), `~/.claude/{skills,commands,agents}` and `~/.claude/CLAUDE.md` are not loaded,
  and neither are the hooks and skills of the plugins those settings enable. The runner's own `--settings` JSON
  (`--exclude-claude-md`) and the repository's `CLAUDE.md` (arm C) still apply. An omitted `--model` now means the CLI default,
  not the operator's `model`; effort is the CLI default too. Pass `--model` explicitly in a campaign.
- **Hook events.** Stream-json runs pass `--include-hook-events`, else only `SessionStart` / `Setup` hooks are reported and a
  `PreToolUse` hook (a command-rewriting hook, say) would be invisible.
- **Row fields.** `child_loaded` is what the stream-json `system`/`init` event reported (`plugins`, `skills`, `slash_commands`,
  `agents`, `mcp_servers`, `hook_events` count, `model`; `agents` is recorded, never counted as a leak); `operator_leak` is true when a plugin is loaded, a skill is not one of the 15
  built-in skills of CLI 2.1.334 (`BUILTIN_SKILLS`), a slash command is plugin-namespaced (`a:b`) or any hook event appears. The user
  `CLAUDE.md`, `model` and `effortLevel` are not in the init event, so `operator_leak` cannot detect them: the guarantee there is
  the `--setting-sources` flag itself. Both fields are null with `--output-format json` or when the run ended before init. The built-in set was read from the pilot transcripts, not from
  a real init event: check the first approved rows (every one must read `false`), and read `child_loaded` of a `true` row before
  trusting it.
- **Not covered.** Auto memory (`~/.claude/projects/<workspace slug>/memory`) is on by default and not tied to a settings source;
  the dir exists empty after the pilot. A `CLAUDE.md` in a parent directory of the workspace is project memory and is still read.

## Use

```bash
# 1. Freeze the tasks (prompts and success commands) before any run.
cat > tasks.json <<'JSON'
{"tasks": [{"id": "T1", "prompt": "Which services consume order.created?",
            "repo": "/abs/path/to/repo", "commit": "<sha>", "success_cmd": "grep -q ..."}]}
JSON

# 2. Dry run (default): plan and estimated run count.
python3 scripts/bench/agent-ab/run.py --tasks tasks.json --results out.jsonl \
  --mesh-binary /path/mesh-mcp --mesh-config /path/mesh-mcp.toml --max-budget-usd 2

# 3. Real run, only once approved.
MESH_AB_APPROVED_RUNS=36 python3 scripts/bench/agent-ab/run.py --execute --tasks tasks.json \
  --results out.jsonl --mesh-binary /path/mesh-mcp --mesh-config /path/mesh-mcp.toml --model <id>
```

Re-running the same command resumes: finished `(task, arm, rep)` rows are skipped, failed rows
are re-run with `--retry-errors`. `--selftest` checks the output parser and the ABBA order.

## Behaviour

- Both arms use `--strict-mcp-config`, so the user's own MCP servers never leak into a run. Arm B
  starts `mesh-mcp run --standalone` with its own audit DB (`<results>.audit.db`), socket and a
  per-run temporary `HOME`, so it never reads or writes the user's `~/.cache/mesh-mcp` index cache
  and never touches a running `meshd`. Consequence: the index is cold at the start of every arm B
  run (the protocol's "warm index" is not reproduced), so B's wall time includes indexing.
- `--warm-home DIR` (optional) copies `DIR/.cache/mesh-mcp` into each arm B/C/F/T run's own HOME, so a large workspace starts warm instead of paying the cold index inside the run.
- The arms rotate per repetition (two arms: A,B then B,A; three: A,B,C then B,C,A then C,A,B). At least 3 reps per cell.
- Arm C (optional, `--arms A B C --routing-file routing.md`) is arm B plus the routing text as the repository's
  `CLAUDE.md`, written for that run and removed after it; a repository with its own `CLAUDE.md` is refused.
  The routing text is the `CLAUDE.md` that `mesh-mcp init --write-ide-config` writes in an empty clone.
- `--exclude-claude-md PATH` keeps an instruction file (the operator's own) out of every arm.
- Each row lists `outside_paths`: paths in tool inputs that leave the task repository. It is a heuristic, so an
  empty list is not proof that nothing outside was read.
- A task with `"repos": {"child-dir": "<commit>"}` is a multi-repository task: `repo` is a workspace whose children are
  separate git repositories. The agent runs in the workspace, each child is reset and checked at
  its own commit, `outside_paths` is relative to the workspace, arm C's `CLAUDE.md` goes at the workspace root (refused if
  one exists) and, without a `mesh_config` in the task, B, C and F index every child as a root.
- Each run needs a clean working tree at the task's `commit`; `--reset-worktree` resets the task
  repo (`git reset --hard` + `git clean -fd`), so use it on a throwaway clone only.
- Tool calls come from the stream-json transcript (default `--output-format stream-json`); with
  `--output-format json` they are null and only `num_turns` is available.
- A paid run's row is never lost: a `success_cmd` timeout or a post-run failure is recorded in the
  row's `error` field with the usage already captured (status stays `ok`, so a rerun does not pay
  twice); a failure before the run (git error, dirty tree) writes an `error` row with no usage.
- `success` is the exit status of the task's `success_cmd`; without one it is null and must be
  judged blind, as the protocol says. Extra `claude` flags go through `--claude-arg`.
