# 9.0 agent A/B, 2026-12-01: 54 runs (`results-2026-12-01.jsonl`)

claude-sonnet-5-5, Claude Code 2.1.333, mesh-mcp p9/base with #163 (version string still 8.0.1), six frozen tasks,
three arms (A without, B connected, C connected + routing `CLAUDE.md`), three repetitions. Total reported cost $5.04.

## Checks
54/54 rows `ok`. All 54 transcripts: no tool input naming the checker, the task file, the configs or paths of the
operator's projects; no tool result showing expected answers; the two marker sentences of the operator's
instruction files absent; routing text in C only; MeshMCP tools present in B and C only. The 4 rows with
`outside_paths` are `../` from a subdirectory, each staying inside the copy.

## Outcomes
- **Success: 54/54.** The tasks do not separate the arms on success.
- **Use of MeshMCP:** B 0/18 runs; C 4/18 runs, all on known-name tasks (T3 twice, T4 twice), 0/9 on multi-step.
  T3 (`analyze_grpc`) returned the right callers marked `ambiguous` (and no server handler); 3 more calls followed
  in the run read. T4 (`analyze_impact`) returned no match, the repository being one MeshMCP reads nothing of.

## Cost (sum of the three per-task medians; delta against A)
| family | arm | reported cost | all tokens | non-cached tokens | tool calls | wall |
| :-- | :-- | --: | --: | --: | --: | --: |
| known-name | A | $0.169 | 295k | 29.3k | 19 | 49 s |
| known-name | B | $0.181 (+7%) | 370k (+25%) | 29.6k (+1%) | 16 | 49 s |
| known-name | C | $0.168 (-1%) | 385k (+30%) | 26.8k (-9%) | 17 | 49 s |
| multi-step | A | $0.391 | 574k | 72.5k | 31 | 74 s |
| multi-step | B | $0.366 (-6%) | 560k (-3%) | 64.5k (-11%) | 27 | 72 s |
| multi-step | C | $0.396 (+1%) | 648k (+13%) | 73.7k (+2%) | 28 | 73 s |

Per task, with n = 3, the cost ranges of B and C overlap A's in 11 of 12 cells. The exception, T5 C below A, made no
MeshMCP call. B never called a tool, so B-A differences are the connected server's presence plus noise.

## What this does and does not show
No measured gain from MeshMCP on these tasks, and no clear cost either. It is **not** a test of the cross-repository
case: every task is a single repository under one root, and the routing text itself says to start from the graph
"for a question that spans several repositories". That is a design flaw of this task set, found after the run.
All repositories are small enough for text search. Read-only lookups, one model, three repetitions.
