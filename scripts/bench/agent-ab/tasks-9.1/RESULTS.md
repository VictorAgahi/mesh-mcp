# Gate 3 of `ask_mesh`, 2026-12-01: 40 of 48 runs (stopped on the operator's request)

claude-sonnet-5-5, Claude Code 2.1.333, `mesh-mcp` built `--features ask-mesh` (p9/49, 751ae00), four arms (A none, C
`ask_mesh` + instruction, D `ask_mesh` forced, E `trace_flow` forced), frozen tasks of `README.md`. 40 attempts: 37 `ok`,
3 `error` (G1, arm C: the repository carries its own `CLAUDE.md`, which the runner will not overwrite; nothing spent).
Reported cost **$3.11** of the $12 ceiling. Runs 41-48 (C1 repetitions 1 and 2) were not made: **C1 has one run per arm**,
so the frozen rule gives **no verdict**. `results-2026-12-01.jsonl` holds the 40 rows.

## Checks
37 transcripts: no tool input names the checker, the task file, the configs, other repositories or the plans; MeshMCP
tools present in C, D, E only; the routing text in C only; the operator's instruction files absent. The `outside_paths`
are `../` inside the copy. All 37 runs succeeded (the tasks do not separate the arms on success). The Mac slept once
(battery) and froze a run for about 30 minutes: the wall time of that run, E1 E rep 1, includes no sleep that the runner
counted (monotonic clock), but treat it as noise. `caffeinate` was added for the rest.

## Numbers (medians of 3; C1: one run)
| task | arm | cost | wall | tool calls | MeshMCP calls | searches/reads after the call |
| :-- | :-- | --: | --: | --: | --: | --: |
| E1 (coverage none) | A | $0.171 [0.075-0.196] | 37 s | 16 | 0 | 15 |
| | D | $0.126 [0.119-0.127] | 32 s | 13 | 1 | 11 |
| | E | $0.124 [0.045-0.136] | 27 s | 10 | 1 | 7 |
| K1 (8 of 8 links) | A | $0.034 [0.029-0.055] | 12 s | 4 | 0 | 3 |
| | D | $0.033 [0.031-0.059] | 13 s | 5 | 1 | 3 |
| | E | $0.034 [0.033-0.070] | 13 s | 5 | 1 | 3 |
| G1 (4 of 4, wildcards) | A | $0.104 [0.090-0.113] | 18 s | 7 | 0 | 7 |
| | D | $0.062 [0.052-0.118] | 21 s | 9 | 1 | 6 |
| | E | $0.064 [0.061-0.119] | 16 s | 7 | 1 | 5 |

Arm C (instruction, no forcing): `ask_mesh` called in **0 of 7** runs; MeshMCP not called at all.

## The frozen rule, applied to what exists
(a) success: holds. (b) searches left after the call, D 20 against A 25: holds. (d), (e) hold (E1 0.74, K1 0.97, G1 0.59 of
A's cost). (f) D $0.221 against E $0.222 on E1+K1+G1: equal. **(c) fails and cannot be rescued**: it needs cost and wall
time lower with separated ranges on 2 of K1, G1, C1; K1 and G1 do not win (K1 is level, G1's cost ranges overlap and its
wall time is higher), so at most C1 could. The outcome is therefore **NO GO** whatever C1's missing runs would show.

## Reading
- On these tasks `ask_mesh` forced is **not distinguishable from `trace_flow` forced** (cost sum $0.221 against $0.222;
  on G1, where `trace_flow` returns 6.5 KB and `ask_mesh` 1.6 KB, both cost about 40% less than A). Whatever the forced
  graph call brings here, the shorter answer is not what brings it.
- The gain on E1 and G1 is a median with overlapping ranges, one model, three runs: an indication, not a saving. The
  tasks are small (cost per run $0.03 to $0.20): little room for any tool.
- E1, where the graph held nothing, still came out cheaper in D and E than in A: with n = 3 and a spread of 2.6x inside
  A, that is noise until shown otherwise, and it is why E1 is a poor control of "a useless call is cheap".
- Not tested: a trace of 20 KB or more on application code. Only example collections (nats.py, nats.java) produce
  one here, and their traces are copies of unrelated examples.
- The unforced arm again shows the real obstacle: the agent does not call the tool when it is only available (0/7 here,
  4/18 in 9.0).
