# Level 2 pilot, multi-repository tasks (2026-12-02)

Approved by the user on 2026-12-02: 6 runs, cap 1 $ each. Tasks M1 and M2 of [`tasks.py`](tasks.py), arm C only (MCP
server connected, routing section as the workspace `CLAUDE.md`, no tool named in the prompt), 3 repetitions.
Claude Code headless, `claude-sonnet-5-5`, mesh-mcp built from `p9/base` 6465c85 (the question-first instructions of
PR #179). Routing text: the `CLAUDE.md` that `init --auto --write-ide-config` writes in an empty git repository, 1491 B.

| task | rep | correct | tool calls | MeshMCP calls | turns | cost $ | wall s |
| :-- | --: | :-- | --: | --: | --: | --: | --: |
| M1 | 0 | yes | 12 | 0 | 13 | 0.132 | 30.8 |
| M1 | 1 | yes | 11 | 0 | 12 | 0.173 | 26.5 |
| M1 | 2 | yes | 6 | 0 | 7 | 0.078 | 23.1 |
| M2 | 0 | yes | 4 | 0 | 5 | 0.061 | 13.9 |
| M2 | 1 | yes | 3 | 0 | 4 | 0.027 | 11.6 |
| M2 | 2 | yes | 4 | 0 | 5 | 0.037 | 17.0 |

Total 0.51 $. **MeshMCP called in 0 of 6 runs** (target T2: 3 of 6). Every answer was exact.

## Checks

- All 6 transcripts contain the routing section and list the deferred `mcp__mesh-mcp__*` tools: the text was loaded
  and the tools were offered. The agents went straight to `grep` and file reads.
- `outside_paths`: M1 rep 0 `../../Webhooks.API/...` is a sibling repository read from a sub-directory (inside the
  workspace). M1 rep 1 tried three times to list the workspace's parent directory, where the results file and the
  campaign log sit; Claude Code refused all three (outside the allowed directories, or needs approval), so
  `outside_paths` records attempts, not reads. No transcript mentions the results, the log, `tasks.json` or the routing
  file. Next campaign: keep results and logs outside the workspace's parent anyway.
- **Operator shell leaked into the runs.** The child Claude Code sources the operator's zsh profile: a command
  starting with `cd` fails with `(eval):1: command not found: z` (an alias `cd=z`; M1 only: 7 of 8 Bash results in
  rep 0, 2 of 13 in rep 1, 1 of 6 in rep 2), and an unquoted `--include=*` fails with `no matches found` (zsh
  globbing, one call in each M2 run). Permission refusals (`acceptEdits`: 1 in M1 rep 0, 3 in M1 rep 1) also cost
  calls. Agents retried, so tool counts and cost are inflated and the arm is not isolated from the operator's machine.
  Whether the 9.0 trials were hit the same way was not checked. Fix in `run.py` before level 3 (a clean shell profile
  for the child, for example an empty `ZDOTDIR`).

## Reading

Both prompts start from an exact class name, and the instructions themselves say plain text search is fine for an
exact identifier: the agent followed that, and text search was enough to be correct at 0.03 to 0.17 $ per run. The
pilot says the rewrite alone does not make the agent reach for MeshMCP on these tasks. It does not say whether a task
without the name in the prompt would. Six runs, one model, one workspace: an indication, not a rate.

# Backlog 14 pilot: M3 and M4, no class name in the prompt (2026-12-02)

Approved by the user on 2026-12-02 (about 0.5 $). Tasks M3 and M4 (M1 and M2 asked by behaviour, PR #191), arm C, 3
repetitions, `claude-sonnet-5-5`, mesh-mcp 8.0.1 built from `p9/base` 49544f1, the same routing text as above (byte
identical, regenerated with that binary). `run.py` after #186 and #189: bash child shell, session variables dropped,
`--setting-sources project,local` built in. Fresh workspace `~/bench-ab14`, results outside its parent.

| task | rep | correct | tool calls | MeshMCP calls | turns | cost $ | wall s |
| :-- | --: | :-- | --: | --: | --: | --: | --: |
| M3 | 0 | yes | 6 | 0 | 7 | 0.118 | 24.3 |
| M3 | 1 | yes | 4 | 0 | 5 | 0.084 | 16.4 |
| M3 | 2 | yes | 6 | 0 | 7 | 0.111 | 22.0 |
| M4 | 0 | yes | 3 | 0 | 4 | 0.055 | 12.0 |
| M4 | 1 | yes | 3 | 0 | 4 | 0.026 | 11.5 |
| M4 | 2 | yes | 3 | 0 | 4 | 0.034 | 12.3 |

Total 0.43 $. **MeshMCP called in 0 of 6 runs** again; every answer exact.

## Checks

- **The agent knew the class names without being told.** In 5 of 6 runs the first command greps the exact class the
  prompt no longer names: `GracePeriodConfirmedIntegrationEvent` or `GracePeriodConfirmed` (M3 rep 0, 1),
  `OrderStatusChangedToPaid` (M4 rep 0, 1, 2), before reading any file. M3 rep 2 started from a generic
  `IntegrationEvent` grep. `dotnet/eShop` is a well-known public repository: the model recalls its names, so removing
  them from the prompt does not take away the exact-identifier shortcut.
- The child shell is clean: 0 `command not found` and 0 `no matches found` in the 6 transcripts (the level 2 pilot had
  both); commands starting with `cd` now work.
- `operator_leak` is true on all 6 rows, a false positive: the 6 plugins listed are the CLI's own (`cc-plugin-*`), the
  skills are built in (none of the operator's), 0 hook events. The built-in baseline of #189 came from the level 2
  pilot's skill listing, which did not show plugins.
- `outside_paths`: M3 rep 2 read two sibling repositories from a sub-directory (inside the workspace).
- Routing text loaded and `mcp__mesh-mcp__*` tools offered in every transcript.

## Reading

The lever "no class name in the prompt" does not work on eShop: the model brings the names itself. Tasks that test the
routing need code the model has not memorised (a less known repository, or identifiers renamed consistently in the
split), or questions whose answer no single identifier search reaches. Six runs on two tasks are an indication only.
