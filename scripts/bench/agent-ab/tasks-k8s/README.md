# Large-scale A/F/T task set "tasks-k8s" (ticket 84, frozen before any run)

The workspace and questions of the pre-registered decisive test ([`~/.claude/plans/v9-DECISIVE-TEST.md`], Amendment 1 and the
Decisions of 2026-12-03). Hypothesis: at scale, questions about who depends on what are answered more accurately or much
more cheaply by an agent forced onto MeshMCP (arm T) than by the same agent with grep (arm A). Arm F (tool offered and the
prompt names it) is run and reported, outside the criterion.

Blind rule that produced this directory: no task, package or module was chosen by what mesh-mcp finds, no mesh-mcp output was
read; the only mesh-mcp action was the timing of a cold and a warm index (below). Targets come from a rule committed before any
answer size existed ([`PREREGISTRATION.md`](PREREGISTRATION.md)); sizes, hops and every rejected candidate are in
[`DERIVATION.md`](DERIVATION.md).

## Workspace

`tasks.py prepare WS` builds `WS/k8s/` from `~/bench-repos/kubernetes` at `16b319ff` (never from its working tree): `kubernetes`
(the monorepo without `staging/src/k8s.io/*`) and the 33 staging modules, 34 repositories, each one commit with a fixed identity
and date, asserted equal to the upstream tree and to `SPLIT_COMMITS`. Plus `WS/cfg/k8s.toml` (one mesh config whose roots are
**all 34 repositories**, identical for every task and arm) and `WS/tasks.json`. `vendor/` is shipped, so the workspace is
realistic (4.03 M lines of source without `vendor/`, 5.47 M with, 446 MB: `tasks.py loc WS`; the scale rule asks for >= 1 M); the prompts
tell the agent to ignore it. The truth is computed on the unsplit tree, which has the module graph `go list` needs (see
DERIVATION.md); keep that tree (`~/bench-truth-k8s/unsplit`) and the workspace's neighbours away from the agents.

## Tasks (prompts in `tasks.py`, `ANSWER.txt` at the workspace root `WS/k8s`, one item per line; scored by F1)

| task | question | answer | scale rule (Amendment 1) |
| :-- | :-- | --: | :-- |
| T1 | packages that would be recompiled if `k8s.io/client-go/util/retry` changed (transitive dependents, a library helper) | 264 import paths | >= 200 items; chains up to 7 hops |
| T2 | same for `k8s.io/kubernetes/pkg/apis/core/helper` (a monorepo package) | 544 | >= 200; up to 7 hops |
| T3 | direct importers of `k8s.io/apimachinery/pkg/util/wait` | 282 | >= 200 |
| S1 | packages that call `sets.New` of `k8s.io/apimachinery/pkg/util/sets` (go/types, not a name match) | 204 | >= 200 |
| M1 | module-level blast radius of `api`, with the chain: lines `Module DependsOn` | 91 lines, 25 modules | 3 hops (max distance 3) |
| M2 | same for `kms` | 22 lines, 11 modules | 3 hops |

All questions fix the build: GOOS=linux GOARCH=amd64, cgo off, default tags, no `vendor/`, no `testdata/`, no test files, no
`hack/tools`; the prompts say so in words and name no tool or mechanism (`tasks.py selftest` bans the product vocabulary).
M1 and M2 pass the scale rule through the 3-hop arm only (small answers); report them per task and read a pooled result with
that in mind. Scoring: **one score per task = F1 of the answer set** (`tasks.py check TASK [FILE]` prints
`f1`, `precision`, `recall`, `missing`, `extra`; its exit status is F1 >= 0.95 and is a pass/fail column, not the score).

## Truth and second pass

First pass: `truth.py` (`go list -deps -json`, and `symuse/main.go` with vendored go/types for S1), derivation and counts in
DERIVATION.md. Second pass (Amendment 1, item 8): **not written here**. An independent agent derives each answer from the
prompts alone, blind to `truth.py` and `expected/` (it needs the unsplit tree or its own build of the module graph, and the
split workspace), writes `TASK.txt` files, and the two are reconciled in the source: `python3 tasks.py check TASK TASK.txt`
prints the disagreement. Both passes share the prompt's definition of a package, so a wrong definition would be wrong in both.
`expected/` holds the answers: keep this directory out of any agent's reach.

## Feasibility: cold index of the whole workspace (timing only)

Frozen binary `~/bench-big/mesh-mcp-29271d5` (p9/base `29271d5`), config `WS/cfg/k8s.toml` (34 roots, vendor included),
`run --standalone` under an isolated HOME, socket and audit DB (`warm.py`; output discarded, never read), macOS arm64, no
other load:

| start | wall | peak RSS (server) |
| :-- | --: | --: |
| cold (empty HOME) | **20.4 s** | **403 MB** (`/usr/bin/time -l`, whole run: 25.8 s with the second start) |
| warm (same HOME, cache present) | 4.0 s | |
| warm (cache copied into a fresh HOME, as `--warm-home` does) | 6.4 s | |

The `initialize` of the server returns only once the index is ready, so the cold time is paid by whichever run starts first
with an empty HOME; with the harness's per-run temporary HOME **every T and F run would pay 20 s** and its wall time would
include indexing. Hence the pre-warm.

## Pre-warm procedure (do this before the T and F runs)

```bash
WS=~/bench-big/ws-k8s
python3 -I tasks.py prepare $WS                          # refuses an existing directory; rebuilds the same commits
rm -rf ~/bench-big/warm-home
/usr/bin/time -l python3 -I warm.py --binary PATH/mesh-mcp --workspace $WS --home ~/bench-big/warm-home   # cold index, prints wall time
python3 -I warm.py --binary PATH/mesh-mcp --workspace $WS --home ~/bench-big/warm-home                     # prints "warm": the cache is read back
python3 ../run.py ... --warm-home ~/bench-big/warm-home     # copied into every B/C/F/T run's own HOME
```

The cache is keyed by the git identity of the repositories (fixed by `SPLIT_COMMITS`) and by the binary version, so it is
valid for exactly this workspace, this binary and this config path: `prepare` and `warm.py` must run on the final paths
(`WS` is not moved afterwards) and the same binary must be used for the runs. Amendment 1 item 4: report the cold time above,
and mark a T row valid only if mesh-mcp loaded and at least one mesh call happened.

## Budget and validity (Amendment 1)

- Paid runs: up to **100 USD including the pilot**; arms A (grep agent), F, T; 3 reps per task and arm; model
  `claude-sonnet-5-5`; 6 tasks x 3 arms x 3 reps = 54 runs. The per-run `--max-budget-usd` cap is **TBD**: set it after the pilot so
  that no arm is truncated (a cap-hit or error row scores 0 for that arm and is reported). No paid run is part of this ticket.
- Scale: workspace >= 1 M lines (4.03 M) and answer >= 200 items or >= 3 hops, per task above.
- Arm A must be a real grep agent (Bash used; check the pilot transcripts). The mesh config roots cover the whole workspace for
  every task and arm. A T row is valid only if mesh-mcp loaded and >= 1 mesh call happened (index pre-warmed); an invalid T row is
  rerun once, then reported as a tool failure (F1 0 for T).
- Report per task and pooled; a pooled WIN that flips when one task is removed is "not robust"; a WIN licenses only "forced onto
  the tool, an agent answers large-scale questions better/cheaper". Kill criterion: `v9-DECISIVE-TEST.md` (mean dF1 >= 0.10,
  or |dF1| < 0.03 and cost(T) <= 0.5 x cost(A)).
- The tool-alone check (what the frozen binary reconstructs of each answer, published before the run) was run after the task
  design was frozen: [`TOOL_CHECK.md`](TOOL_CHECK.md), `tool_check.py`.
- A row whose transcript touches `tasks.json`, the `tasks-k8s` directory or `expected/` (run.py `outside_paths`) is invalid.

## Limits

- Not held out: kubernetes is public and the model knows it; packages, paths and `go list` semantics are in its memory. The
  prompts fix exact packages, so memorisation helps only partly (the answer sets are 200+ long).
- Build constraints: the truth is the linux/amd64 build. A tool or an agent reading raw sources without evaluating `//go:build`
  and file suffixes over-reports other-OS-only edges; this lowers precision for every arm that does so, by design of the question.
- M1/M2: the shipped `go.mod` and `staging/publishing/rules.yaml` describe module dependencies approximately and help every arm.
- T1 and T2 answers are almost entirely inside `kubernetes` (253 of 264, 544 of 544), so they stress depth, not cross-repository
  reach; T3, S1, M1 and M2 cross repositories (11, 21, 25, 11 modules).
- Second pass (2026-12-03, independent agent from the prompts alone): T1 264, T2 544, S1 204, M2 22 identical; T3 and M1
  identical once the nested module `code-generator/examples` is excluded (it counted it: +5 packages, +2 lines), which the
  prompts now state.
- Not verified here: a paid `run.py` run on this workspace (only its dry run was executed: 54 runs planned, shell probe ok, `--warm-home` accepted; the
  T/F arms were not started).

## Run

```bash
python3 -I test_tasks.py && python3 -I tasks.py selftest          # nothing spent, no clone needed
python3 -I tasks.py prepare ~/bench-big/ws-k8s                     # then the pre-warm above
# DRY RUN only (no --execute); a paid run needs the user's approval and MESH_AB_APPROVED_RUNS=<N>
python3 ../run.py --tasks ~/bench-big/ws-k8s/tasks.json --arms A F T --reps 3 --results ~/bench-results/k8s/results.jsonl \
  --exclude-claude-md "$HOME/.claude/**" --mesh-binary ~/bench-big/mesh-mcp-29271d5 --mesh-config UNUSED_EACH_TASK_HAS_ITS_OWN \
  --warm-home ~/bench-big/warm-home --model claude-sonnet-5-5 --max-budget-usd CAP_TBD --reset-worktree \
  --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp
```
