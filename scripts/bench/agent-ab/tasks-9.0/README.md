# 9.0 agent A/B task set (frozen before any run)

Six read-only questions on public repositories, judged by exact set equality (`tasks.py check`; a partial answer
fails). Truth: sources read and searched at the pinned commits, without mesh-mcp. **No campaign has been run.**

Two families, **reported separately, never pooled**:

- `known-name` (T3, T4, T5): the prompt names the RPC, queue or event to look up. Text search is expected to be
  enough; this family shows what having MeshMCP costs or saves then.
- `multi-step` (N1, N2, N3): the answer's names are not all in the prompt, or several hops must be followed (event
  wiring defects, a chain through two sagas, topic names behind configuration keys). These are shapes MeshMCP says it
  helps with, so this family can favour it.

**Selection.** By repository coverage as measured on the event benchmark *before* the questions were written. Each
family has a repository MeshMCP reads none of (T4, N3) and one it reads fully (T5, N2); the third is outside the
event benchmark (T3, gRPC) or partly read (N1). Not a random sample, and whoever wrote it knows the tool. N1's and
N3's repositories were held out of development. For N1 to N3 mesh-mcp was not queried on the question at all.

**Limits.** Lookup questions only: no bug fix, no code change. Three tasks per family and three repetitions give an
indication, not a savings figure. The index is cold at each B or C run (the runner isolates `HOME`). Arm B measures
the MCP server as connected, with no instruction to use it; arm C adds the routing section `init --write-ide-config`
installs. Every arm can run `Bash` (observed in the first trial, although `--allowedTools` does not name it), so an
agent could in principle read files outside its copy, this checker included: check each row's `outside_paths` and
the transcripts before trusting a success.

**Why the set changed.** The first version (T1 to T6) named an exact identifier in every prompt, the case where the
product's routing text says plain text search is right. T1, T2 and T6 were replaced by N1 to N3.

## Run

```bash
python3 tasks.py prepare ~/bench-ws/ab-9.0
python3 ../run.py --tasks ~/bench-ws/ab-9.0/tasks.json --arms A B C --routing-file ~/bench-ws/ab-9.0/routing.md \
  --exclude-claude-md "$HOME/.claude/**" --results ~/bench-ws/ab-9.0/results.jsonl --mesh-binary PATH/mesh-mcp \
  --mesh-config ~/bench-ws/ab-9.0/cfg/eShop.toml --model MODEL --max-budget-usd 1 --reps 3 --reset-worktree \
  --claude-arg=--setting-sources --claude-arg=project,local \
  --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp
```

That is a dry run. A paid run also needs `--execute` and `MESH_AB_APPROVED_RUNS=<N>`.

- `--allowedTools mcp__mesh-mcp`: without it a headless run is expected to refuse the MCP calls, which would
  cripple arm B. Check `mesh_tool_calls` in the first B row.
- `--setting-sources project,local` keeps the operator's hooks and plugins out of every arm, and
  `--exclude-claude-md` the operator's instruction files (check the transcripts: the setting source list alone did
  not do it in earlier campaigns). Do not set `CLAUDE_CODE_DISABLE_CLAUDE_MDS`: it would also hide arm C's file.
- `routing.md`: in an empty clone of a task repository, `mesh-mcp init --write-ide-config`, then copy `CLAUDE.md`.
- Started from inside a Claude Code session, unset its `CLAUDE*` variables first: they reach the child agent.
- `--reset-worktree` is destructive: it is only safe on the throwaway copies `prepare` makes.

## Trials (2026-12-01, Claude Code 2.1.333, claude-sonnet-5-5, one run each, not part of any campaign)

| run | task | success | tool calls | MeshMCP calls | reported cost |
| :-- | :-- | :-- | --: | --: | --: |
| arm A | T1 (since removed) | yes | 6 | - | $0.079 |
| arm B | T1 (since removed) | yes | 3 | 0 | $0.072 |
| arm C | T5 | yes | 6 | 0 | $0.099 |

In B the server was connected (tools in the deferred list, instructions delivered, one indexing pass audited). In C
the transcript shows the routing text loaded from the copy's `CLAUDE.md` and none of the operator's instruction
files; the file was removed afterwards. No path outside the copy was listed.

**Permission check** (arm B, a prompt that asks for one MeshMCP call, on a repository no longer in the set): with
`--allowedTools mcp__mesh-mcp` the headless run loaded the schema with `ToolSearch`, called `analyze_impact`, got
an answer (no tool error, one `SUCCESS` row in the audit database); reported cost $0.043. It was not run without
the flag, so whether the flag is required is not established. It says nothing about whether an agent chooses to
call the tools.
