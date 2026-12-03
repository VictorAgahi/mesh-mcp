# A/F run on tasks-17 (2026-12-03)

Approved by the user (value before routing, envelope 1-2 $). Tasks T1, T2, T3 of [`tasks.py`](tasks.py) (after #198),
arms A (no MeshMCP) and F (MeshMCP connected, the prompt names its tools: `FORCED` in `run.py`), 3 repetitions, rotated.
Claude Code headless, `claude-sonnet-5-5`, mesh-mcp built from `p9/base` 286703a (after #195, #196, #197: it reads all
three tasks, site counts 5+5, 3+2, 3+2), cap 0.5 $ per run, run in three slices (one task each, cost summed between).

| task | arm | rep | correct | tool calls | MeshMCP calls | turns | cost $ | wall s |
| :-- | :-- | --: | :-- | --: | --: | --: | --: | --: |
| T1 | A | 0 | yes | 6 | 0 | 7 | 0.102 | 23.8 |
| T1 | A | 1 | yes | 9 | 0 | 10 | 0.099 | 22.6 |
| T1 | A | 2 | yes | 6 | 0 | 7 | 0.066 | 19.3 |
| T1 | F | 0 | yes | 7 | 1 | 8 | 0.133 | 19.4 |
| T1 | F | 1 | yes | 7 | 0 | 8 | 0.080 | 19.6 |
| T1 | F | 2 | yes | 7 | 0 | 8 | 0.081 | 19.8 |
| T2 | A | 0 | yes | 7 | 0 | 8 | 0.113 | 20.8 |
| T2 | A | 1 | yes | 5 | 0 | 6 | 0.076 | 16.1 |
| T2 | A | 2 | yes | 6 | 0 | 7 | 0.080 | 19.0 |
| T2 | F | 0 | yes | 9 | 0 | 10 | 0.111 | 17.7 |
| T2 | F | 1 | yes | 6 | 0 | 7 | 0.090 | 17.9 |
| T2 | F | 2 | yes | 6 | 0 | 7 | 0.077 | 17.8 |
| T3 | A | 0 | yes | 4 | 0 | 5 | 0.069 | 12.5 |
| T3 | A | 1 | yes | 4 | 0 | 5 | 0.042 | 13.0 |
| T3 | A | 2 | yes | 5 | 0 | 6 | 0.043 | 13.1 |
| T3 | F | 0 | yes | 6 | 1 | 7 | 0.080 | 12.8 |
| T3 | F | 1 | yes | 6 | 1 | 7 | 0.046 | 13.4 |
| T3 | F | 2 | yes | 6 | 1 | 7 | 0.059 | 13.1 |

Total 1.45 $. **18 of 18 correct.** Arm A: mean 0.077 $, 5.8 tool calls, 17.8 s. Arm F: mean 0.084 $, 6.7 tool calls,
16.8 s; MeshMCP called in 4 of 9 F runs (T1 1 of 3, T2 0 of 3, T3 3 of 3).

## Checks

- Every F run loaded the MeshMCP tools (ToolSearch) and most then answered from `grep` and file reads. T2 F rep 0: one
  targeted grep (`topics =`, `TopicPartition`, `.send(`, `sendDefault`), four file reads (consumer config, both
  `application.yml`, the service), one check grep, the answer: right, 0.11 $.
- `operator_leak` is true on all rows: the CLI's own `cc-plugin-*` plugins (backlog COULD), not the operator's.
- MeshMCP shows lower-cased topic keys (`pizza_status`, `library-events.retry`); no run copied them: the agents
  checked the case in the code. It stays a product defect (backlog).

## Reading

On these three single-repository questions, chosen where one grep is not enough and made readable by MeshMCP first, a
capable agent answers right with a handful of targeted greps and reads, at the same cost as when it uses MeshMCP.
Naming the tool in the prompt does not make it prefer the tool, and using it does not change the outcome. Nine runs per
arm on three small repositories are an indication, not a measure of scale: the question where the tool could matter
(many repositories, large code bases, questions over hundreds of sites) is not tested here.
