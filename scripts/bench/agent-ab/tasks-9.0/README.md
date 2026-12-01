# 9.0 agent A/B task set (frozen before any run)

Six read-only questions on public repositories, judged by exact set equality (`tasks.py check`; a partial answer
fails). Truth: sources read and grepped at the pinned commits, without mesh-mcp.

**Selection.** By mesh-mcp's coverage as measured on the event benchmark *before* the questions were written, so the
set is not made of its good cases: two well-read repositories (T1, T5), two partly read (T2, T6), one where it reads
nothing (T4) and one gRPC question on a repository outside the event benchmark (T3). It is not a random sample, and
whoever wrote it knows the tool. T6's repository was held out of development.

**Limits.** Lookup questions only: no bug fix, no code change. The index is cold at each B run (the runner isolates
`HOME`). No routing text (`CLAUDE.md` / `AGENTS.md`) tells the agent to use MeshMCP, unlike the pilot protocol's
`init --write-ide-config`: this measures the MCP server as connected. Both arms can run `Bash` (observed in the
trial, although `--allowedTools` does not name it), so an agent could in principle read files outside its copy,
this checker included: look for such paths in the session transcripts before trusting a success.

## Run

```bash
python3 tasks.py prepare ~/bench-ws/ab-9.0
CLAUDE_CODE_DISABLE_CLAUDE_MDS=1 python3 ../run.py --tasks ~/bench-ws/ab-9.0/tasks.json \
  --results ~/bench-ws/ab-9.0/results.jsonl --mesh-binary PATH/mesh-mcp \
  --mesh-config ~/bench-ws/ab-9.0/cfg/eShop.toml --model MODEL --max-budget-usd 1 --reps 3 --reset-worktree \
  --claude-arg=--setting-sources --claude-arg=project,local \
  --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp
```

That is a dry run. A paid run also needs `--execute` and `MESH_AB_APPROVED_RUNS=<N>`.

- `--allowedTools mcp__mesh-mcp`: without it a headless run is expected to refuse the MCP calls, which would
  cripple arm B. Check `mesh_tool_calls` in the first B row.
- `--setting-sources project,local` and `CLAUDE_CODE_DISABLE_CLAUDE_MDS=1` keep the operator's hooks, plugins and
  instruction files out of both arms.
- `--reset-worktree` is destructive: it is only safe on the throwaway copies `prepare` makes.

## Trial (2026-12-01, T1, one run per arm, Claude Code 2.1.333, claude-sonnet-5-5)

Both arms succeeded; reported cost $0.079 (A) and $0.072 (B). In B the server was connected (its tools in the
deferred list, its instructions delivered, one indexing pass in the audit database) and **no MeshMCP tool was
called**, so `--allowedTools mcp__mesh-mcp` is still untested. Neither transcript names a path outside the copy.
One run per arm: no comparison can be drawn.
