# 9.0 agent A/B task set (frozen before any run)

Six read-only questions on public repositories, judged by exact set equality (`tasks.py check`; a partial answer
fails). Truth: sources read and grepped at the pinned commits, without mesh-mcp.

**Selection.** By mesh-mcp's coverage as measured on the event benchmark *before* the questions were written, so the
set is not made of its good cases: two well-read repositories (T1, T5), two partly read (T2, T6), one where it reads
nothing (T4) and one gRPC question on a repository outside the event benchmark (T3). It is not a random sample, and
whoever wrote it knows the tool. T6's repository was held out of development.

**Limits.** Lookup questions only: no bug fix, no code change. The index is cold at each B or C run (the runner
isolates `HOME`). Arm B measures the MCP server as connected, with no instruction to use it; arm C adds the routing
section `init --write-ide-config` installs. Every arm can run `Bash` (observed in the first trial, although
`--allowedTools` does not name it), so an agent could in principle read files outside its copy, this checker
included: check each row's `outside_paths` and the transcripts before trusting a success.

**Design flaw found by the trials.** All six prompts name an exact identifier (a topic, class, queue or RPC), and
the product's own routing text says plain text search is the right tool for an exact identifier. As written, the set
mostly cannot show whether the graph helps on questions that text search answers poorly (a flow across several
hops, "which events have no consumer"). Do not run the campaign without deciding on that.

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

## Trial (2026-12-01, T1, one run per arm, Claude Code 2.1.333, claude-sonnet-5-5)

Both arms succeeded; reported cost $0.079 (A) and $0.072 (B). In B the server was connected (its tools in the
deferred list, its instructions delivered, one indexing pass in the audit database) and **no MeshMCP tool was
called**, so `--allowedTools mcp__mesh-mcp` is still untested. Neither transcript names a path outside the copy.
One run per arm: no comparison can be drawn.

Arm C, one run on T5 (not part of any campaign): success, reported cost $0.099, 6 tool calls, **0 MeshMCP calls**.
Checked in the transcript: the routing text was loaded from the copy's `CLAUDE.md`, the operator's own instruction
files appear nowhere, the file was removed afterwards, no path outside the copy was listed. Whether a headless run
may call the MCP tools with `--allowedTools mcp__mesh-mcp` is still untested.
