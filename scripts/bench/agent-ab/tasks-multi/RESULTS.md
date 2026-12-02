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
  workspace). M1 rep 1 listed the workspace's parent directory (`ls -la`), where the results file and the campaign log
  sit; the transcript shows no read of them. Next campaign: keep results and logs outside the workspace's parent.
- **Operator shell leaked into the runs.** Every Bash result starts with `(eval):1: command not found: z`, and
  unquoted `--include=*.cs` failed with `no matches found`: the child Claude Code sources the operator's zsh profile
  (an alias `cd=z`, zsh globbing). Agents retried, so tool counts and cost are inflated and the arms are not isolated
  from the operator's machine. The 9.0 trials ran under the same profile. Fix in `run.py` before level 3 (a clean
  shell profile for the child, for example an empty `ZDOTDIR`).

## Reading

Both prompts start from an exact class name, and the instructions themselves say plain text search is fine for an
exact identifier: the agent followed that, and text search was enough to be correct at 0.03 to 0.17 $ per run. The
pilot says the rewrite alone does not make the agent reach for MeshMCP on these tasks. It does not say whether a task
without the name in the prompt would. Six runs, one model, one workspace: an indication, not a rate.
