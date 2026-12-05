# Vision, test protocol, release criteria (1.0.0)

The three working files: this one, [`backlog.md`](backlog.md), [`sprint.md`](sprint.md). Nothing else.

## Vision

An agent working across several repositories learns who produces, consumes and reacts to a thing in fewer
tokens than with text search, and is never told something false.

Order of priority:
1. **Never false.** A gap is announced; "not statically resolved" never reads as "nobody does it".
2. **Cheap to read.** A short default answer, each step with its `path:line`.
3. **Finds sites without configuration**, applications before libraries.
4. **Actually called** by the agent without being told to.

Not goals for 1.0.0: new languages, an eleventh tool, any claim of agent savings that was not measured.

## Where we stand

| measure | value | source |
| :-- | :-- | :-- |
| Golden events | tp 352, fp 1, fn 14, chains 36/40, hash `f957e7c3bd72` | `scripts/golden/REFERENCE.md` |
| `trace_flow` size, 40 chains | total 66446 B, median 1633, max 3115 (frozen reference for R4: 70955, 1702, 3834) | `response_sizes.py` after #183 and #182 |
| Zero-config recall, applications | 117/314 (37.3%), median 72.7%, 4 of 9 repos at 0 | `scripts/golden/REFERENCE.md` |
| Zero-config recall, libraries | 423/807 (52.4%), median 56.0%, 0 of 12 at 0 | `scripts/golden/REFERENCE.md` |
| Agent A/B, one-repository tasks | 54/54 correct; tool called 0/18 unprompted, 4/18 with instructions | `scripts/bench/agent-ab/tasks-9.0/RESULTS.md` |
| Level 2 pilot, multi-repository tasks | 6/6 correct; tool called 0/6 with the question-first instructions | `scripts/bench/agent-ab/tasks-multi/RESULTS.md` |
| Agent, forced use | cost +13%, duration -8%, tool calls -26% | same |

The recall figures use a scanner corrected after reading MeshMCP output, so they favour it
(`scripts/bench/eda/results/FRESH.md`). No savings measure exists on a multi-repository task; the level 2 pilot measured adoption only.

## Test protocol

### Level 1: free, every change

| when | run | pass |
| :-- | :-- | :-- |
| always | `make affected`, `make lint`, `make fmt`, `python3 -I scripts/dev/drift.py .` | all clean |
| extraction or shared engine | `make verify TARGET=<name> EXPECT=<sha12 of base>` | two identical runs; every delta explained |
| extraction | in `scripts/bench/eda/`: `python3 compare.py --binary <bin> --label <run> --baseline results/<previous> --fail-on-loss` | no site lost |
| `trace_flow` text | `python3 scripts/golden/response_sizes.py <bin>`, `make verify` (the scorer parses that text) | sizes under the ceilings below |

### Level 2: adoption pilot, after a change to instructions or tool descriptions

6 runs (`scripts/bench/agent-ab/run.py`, 2 multi-repository tasks, 3 repetitions, instructions arm, no tool named
in the prompt). Measure: did the agent call MeshMCP. About 0.09 $ per run at the 2026-12-01 prices, so about 0.6 $.
Each campaign needs the user's explicit approval. Tasks: `scripts/bench/agent-ab/tasks-multi/` (M1, M2); first run 2026-12-02.

### Level 3: release A/B, once

Protocol of [`../pilot-scorecard.md`](../pilot-scorecard.md): at least 6 fresh tasks, 3 repetitions per arm, tasks and
decision rule frozen before the first run, at least one multi-repository task and one the tool may lose.
Explicit approval, with the task list and a spend ceiling.

## Release criteria

### Blocking

| id | criterion |
| :-- | :-- |
| R1 | Linux CI green (fmt, clippy 0 warnings, tests, determinism, doctor), `drift.py` clean, `platforms.yml` (macOS, Windows) green once on the release commit |
| R2 | Golden: tp >= 352, fp <= 1, fn <= 14, chains >= 36/40, two identical runs |
| R3 | Recall, no regression: applications >= 117/314 and <= 4 repos at 0; libraries >= 423/807 and 0 at 0; medians >= 72.7% and 56.0% |
| R4 | `trace_flow` on the 40 chains: total <= 70955 B, median <= 1702, max <= 3834 |
| R5 | `trace_flow` default page <= 5000 B on the multi-repository query set; every cut announced; no golden step lost |
| R6 | Secret canary absent from every tool output |
| R7 | kubernetes, back to back with the 8.0.1 binary: boot and peak memory <= 8.0.1 x 1.10 (reference 6.4 s, 319 MB, `docs/baselines/8.0.1/README.md`) |
| R8 | An existing 8.0.1 install handles 1.0.0 correctly (install script, tags) |
| R9 | Level 3: success with MeshMCP not lower than without. README claims a gain only where ranges are separate on most multi-step tasks |

### Targets (proposed, not yet approved by the user; missing one does not block)

| id | target | today |
| :-- | :-- | :-- |
| T1 | Applications never used for fixing: >= 50% of sites, at most 2 in 9 repos at 0 | 37.3%, 4 in 9 |
| T2 | Level 2: MeshMCP called unprompted in at least 3 of 6 runs | 0 of 6 (2026-12-02) |

T1 needs a new set of unseen applications: once a repository is read to fix MeshMCP it stops counting.
