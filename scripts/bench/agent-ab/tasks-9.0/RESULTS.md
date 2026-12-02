# 9.0 agent A/B, 2026-12-01: 54 runs (`results-2026-12-01.jsonl`)

Raw rows of both campaigns are readable at tag `pre-cleanup`, in this folder.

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

## Arm D: use forced (18 runs, `results-2026-12-01-armD.jsonl`)

Diagnostic, not the product's behaviour. As B, with this appended to each prompt: "Before anything else, call the tool
of the MCP server `mesh-mcp` that fits this question (load its schema with ToolSearch if needed). After that, use
whatever tools you need to check or complete the answer." No tool is named. Compared with arm A of the campaign.

**Run history.** The first launch stopped on the account's 5-hour limit after 12 completed runs: 6 attempts ended
`error` (5 spent nothing, 1 was cut after one tool call, $0.027). Those 6 were rerun after the reset with
`--retry-errors`. The data file keeps all 24 attempts. Total reported cost $2.01.

**Checks.** 18/18 completed runs called MeshMCP first (after `ToolSearch`), 18/18 succeeded; no checker or answer
access found in the transcripts, no `outside_paths`.

| task | site coverage | what the first answer held | cost | wall | all tokens | tool calls |
| :-- | --: | :-- | --: | --: | --: | --: |
| T5 | 100% | all 9 files, 3.4k chars | -27% (overlap) | -48% | -14% | -57% (overlap) |
| N2 | 100% | 47k chars (6 of 7 names on page 1 when asked from the event after the campaign) | +59% | -13% (overlap) | +79% | -33% (overlap) |
| N1 | 86% | none of the 3 defects, 16k chars | +39% | +12% (overlap) | +40% | 0% (overlap) |
| T4 | 0% | no match, two calls | -9% (overlap) | +24% | +46% | +100% |
| N3 | 0% | an AsyncAPI export of ~600 chars | -27% (overlap) | -9% (overlap) | -18% (overlap) | -50% |
| T3 | not measured | callers, marked ambiguous, 1.5k chars | +58% (overlap) | +40% | +80% | +100% |

Medians of 3 against A's; "(overlap)" means the two min-max ranges intersect. Sum of the six medians: cost +13%,
wall -8%, all tokens +32%, non-cached tokens +14%, tool calls -26%. Success identical.

**Reading.** Site coverage does not order the gains: the two 100% tasks go opposite ways on cost. The one clear speed
gain is where a single compact answer held everything (T5); the clearest extra cost with a covered repository is
where the answer was very large (N2) or missed what was asked (N1). That is an interpretation of one task each.
N3 got cheaper after an answer carrying nothing useful: the appended sentence or chance moves results by this much,
so single-task differences of that size are not evidence of the tool. D was not interleaved with A, and 6 runs came
hours later. Three coverage levels on a few repositories cannot give a correlation.
