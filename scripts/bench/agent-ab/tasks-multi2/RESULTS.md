# A/F/T pilot on tasks-multi2 (2026-12-03)

Ticket 83. Three small pilots, one run per cell, on the multi-repository set of [`tasks.py`](tasks.py) (tickets 80, 82).
Arms: A (no MeshMCP), F (MeshMCP connected, the prompt names its tools: `FORCED` in `run.py`), T (as F, with `Grep`, `Glob`
and `Bash` removed, ticket 82). Claude Code headless, `claude-sonnet-5-5`, mesh-mcp built from `p9/base` 4e9da39 (after
#202), workspace `~/bench-ws/multi2/ws` (`tasks.py prepare`). Raw rows and campaign logs are outside the repository:
`~/bench-results/multi2/results.jsonl` (pilot 1), `results-pilot2.jsonl`, `results-pilot3.jsonl`, `campaign-pilot*.log`.

| pilot | task | arm | F1 threshold | correct | F1 | missing | tool calls | MeshMCP calls | turns | cost $ | wall s |
| :-- | :-- | :-- | --: | :-- | --: | --: | --: | --: | --: | --: | --: |
| 1 | MM2 | A | 0.9 | yes | n/r | n/r | 9 | 0 | 10 | 0.179 | 41.4 |
| 1 | MM2 | F | 0.9 | yes | 0.906 (1) | 17 (1) | 9 | 0 | 10 | 0.178 | 40.8 |
| 2 | MM2 | A | 0.95 | no | 0.906 | 17 | 18 | 0 | 19 | 0.290 | 73.2 |
| 2 | MM2 | F | 0.95 | no | 0.906 | 17 | 13 | 0 | 14 | 0.209 | 58.1 |
| 2 | MM2 | T | 0.95 | no | 0.900 | 18 | 30 | 22 | 31 | 0.473 | 105.4 |
| 3 | DR1 | A | exact | yes | 21 of 21 | 0 | 5 | 0 | 6 | 0.143 | 22.2 |
| 3 | DR1 | T | exact | yes | 21 of 21 | 0 | 15 | 5 | 16 | 0.306 | 41.7 |

n/r: not recorded (pilot 1 predates `verdict` in the row). (1) from the pilot-1 reading that led to ticket 82
(`README.md`: precision 1.0, recall 0.828), not from a row.

Total 1.78 $ of the 3 $ pilot envelope (seven runs). Model, binary and commits are the same in every row; each row's
`commit` field pins the repositories.

## Pilots

- **Pilot 1 (MM2, A and F, threshold 0.9).** Both pass, 0.179 $ and 0.178 $. F called MeshMCP 0 times although the
  prompt named the tools and the server was loaded (`child_loaded.mcp_servers` = `mesh-mcp`): it answered from `grep`. Its
  answer missed exactly the 17 `Payments` read-model projector lines and still passed at 0.9. That is why ticket 82 raised
  `F1_THRESHOLD` to 0.95 and added arm T.
- **Pilot 2 (MM2, A/F/T, threshold 0.95).** All three fail. A and F reach F1 0.906 (precision 1.0, recall 0.828, the same 17
  `Payments` projector lines missing); A used 18 tool calls for 0.29 $, F 13 for 0.21 $ and again 0 MeshMCP calls. T (22 MeshMCP
  calls of 30) reached F1 0.900 for 0.47 $: the same 17 projector lines and one more (`ReplyToMeetingCommentAddedDomainEvent`
  record, `Meetings`). Nobody finds the 17 projector lines although the prompt names "an updater of a read model" as a
  reaction.
- **Pilot 3 (DR1, A/T).** Both exact (21 of 21). A: 5 tool calls, 0.143 $, 22 s. T: 15 tool calls of which 5 MeshMCP, 0.306 $,
  42 s.

## The tool alone (`tool_check.py`, no agent, binary of 4e9da39)

| task | expected | found | tool lines not expected | F1 |
| :-- | --: | --: | --: | --: |
| MM1 | 8 | 0 (consumer side 8 of 8) | 0 | n/a |
| MM2 | 99 | 81 | 0 | 0.900 |
| DR1 | 21 | 21 | 0 | exact |
| DR2 | 52 | 52 | 15 | 0.874 |

Re-run for this write-up, same numbers. The 15 DR2 extras are `handle` rows in the repository that owns the aggregate
(`CourierCreatedEvent` in `drestaurant-courier`, `OrderRejectedEvent` in `drestaurant-order`, ...): an aggregate rebuilding its
own state with `@EventSourcingHandler`, which the task does not count as a reaction. MM1 is 0 because the integration events
go through `IEventsBus`, which the readers do not take as a producer (backlog).

## Reading

n=1 per cell: an indication, not a measure. On this multi-repository set an agent with `grep` ties or beats the tool at half
the cost (MM2 A 0.29 $ and F 0.21 $ against T 0.47 $, same F1 to the third decimal; DR1 A 0.14 $ against T 0.31 $, both exact).
Offered the tool and told to use it (F), the agent did not (0 MeshMCP calls in both F runs). Forced onto it (T), it reaches the
tool's own coverage (MM2 0.900 against the tool alone 0.900) and no further. The only lines that discriminate on this set, the
17 `Payments` projector `When(X)` methods, are a tool gap: no arm finds them.

The full run (24 USD envelope) was NOT run (lead's recommendation after pilot 3, 2026-12-03): on every pilot cell
grep tied or beat the tool at about half the cost, F never called the tool, so more repetitions would confirm the same
reading at up to 24 USD; the MM2 gap is in the tool's readers, not in the sampling, so the product fix (ticket 83) comes
first and a single MM2 arm-T rerun (~0.5 USD) measures it.

## Limits

- One run per cell; no variance estimate. A different seed could move A or F on MM2 by the 17 projector lines either way.
- MM1 and DR2 were not run with an agent; only the tool alone was measured on them.
- The MM workspace is a split of a monolith whose package manifest is in no repository, so the tool reads no producers there
  (README "Split effect"); a loss on MM2 and MM1 partly comes from the workspace shape.
- Both systems are in the corpus the extraction was tuned on (README "Limits").
