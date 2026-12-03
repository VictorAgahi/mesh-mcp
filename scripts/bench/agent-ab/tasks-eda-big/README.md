# tasks-eda-big: event-flow questions at scale (ticket 85, decisive test Amendment 2)

Six read-only questions about how events flow in three real systems at pinned commits, one workspace, scored by F1 against
`expected/<ID>.txt`. Truth first pass: `truth/` and `DERIVATION.md`; second pass by another agent (below); rules fixed before
any run: `PREREGISTRATION.md`. mesh-mcp was never run or read to build any of it (blind rule). **No paid run is part of this ticket.**

| id | system | question | scored rows | ignored | farthest hop |
|---|---|---|---|---|---|
| E1 | saleor | entry points (GraphQL mutation, Celery task, view) from which `WebhookPlugin.order_updated` can run | 37 | 3 | 8 |
| E2 | saleor | entry points that can trigger the `ORDER_FULLY_PAID` webhook | 17 | 3 | 10 |
| E3 | saleor | entry points that can trigger `PRODUCT_VARIANT_OUT_OF_STOCK` (direct trigger, no plugin manager) | 24 | 3 | 15 |
| E4 | saleor | what `handle_fully_paid_order` sets off: events, notifications, email tasks | 18 | 1 | 9 |
| E5 | novu | `POST /v1/events/trigger`: queue topics, workers, producers, step use cases | 23 | 2 | 20 |
| E6 | vendure | places that publish an event which ends as a job on `update-search-index` | 26 | 0 | 8 |

Ambiguities and the reason of every ignored row: `DERIVATION.md`. Traps worth knowing: the `webhook_events_info` annotations of
mutations (3 of E1's 37 rows, 2 of 17, 3 of 24); the `..._IN_CHANNEL` sibling event names; `WEBHOOK_EVENTS_FOR_*` sets that only
pre-fetch webhooks; worker topics config in novu (`worker-topics.ts`).

## Workspace (identical for every task and arm)
`python3 -I tasks.py prepare ~/bench-big/ws-eda [--clones ~/bench-big/src-eda]` builds `run/eda/{saleor,novu,vendure}` (full trees from
clones that hold every blob, not the sparse clones), one commit each (identity `ab-eda`, date 2000-01-01, `main`) under `WS/run/eda/` (the agent's cwd, alone in its parent), the commit hash
asserted (`SPLIT_COMMITS`: saleor `9394e214`, novu `b2a4180a`, vendure `7f9aa091`, reproduced by two independent builds), `WS/meta/eda.toml`
(roots = the three repositories, contracts engine on) and `WS/meta/tasks.json` (its `success_cmd` points at `tasks.py` next to `expected/`: kept
outside the agent's cwd and its parent; a shell can still walk up, so run.py `outside_paths` also flags any tool input naming the harness files: tasks*.json, the config, tasks-eda-big, second-pass, scout-; the scout and second-pass files live in ~/bench-truth-eda, outside ~/bench-big). Upstream commits: saleor `d2f08adc`, novu `8f4994ac`, vendure
`eecc0c62`.
- Left out: agent-instruction files (`AGENTS.md`, `CLAUDE.md`, `GEMINI.md`, `copilot-instructions.md`, `.cursorrules`, anything under
  `.claude/`, `.cursor/`, `.agents/`, ...): saleor 13 paths (`AGENTS.md`, two `CLAUDE.md` links, `.claude/skills/*`), novu 124 (`.agents/skills`, `.cursor`,
  `.claude/skills` link, `AGENTS.md` x5, `CLAUDE.md` x2, ...) and its submodule link `.source` (objects not in the clone), vendure 5 (`.claude`, `.cursor`,
  two `AGENTS.md`). The novu `enterprise/packages/*/src` symlinks point into that missing submodule and dangle, as upstream.
- Lines of code (`tasks.py loc`, `wc -l` of tracked `.py .ts .tsx .js .jsx .mjs .cjs .graphql .sql .sh .html .css .scss`): all code files
  **2.91 M** (saleor 0.91, novu 1.37, vendure 0.63); without tests, e2e, fixtures and migrations **1.68 M**; also without generated code
  (novu `libs/internal-sdk`, `.d.ts`, `generated`) **1.47 M**. The scale rule (>= 1 M) holds on every cut. Answers are < 200 rows: the tasks
  qualify by the >= 3 hops arm.
- Disk: 0.82 GB workspace, 0.65 GB source clones in `~/bench-big/src-eda`.

## Arms and the runner (`../run.py`)
A = shell, no mesh; F = mesh offered and named (plus the shell); T = F without Bash/Grep/Glob/Agent; **M = memorisation control, no tool
at all** (`--tools ""`, no MCP, the final message is written to `ANSWER.txt` by the runner and scored like any row; valid only with
`tool_calls == 0`). Drop rule: a task with mean F1(M) >= 0.5 is dropped from the pooled criterion. Run M first (`--arms M --reps 1`, a few cents).
- Shell (Amendment 2.3): `--shell unrestricted` (default) adds `--allowedTools Bash` to A, B, C and F, and `mcp__mesh-mcp` wherever the server is
  loaded; T keeps Bash disallowed and gets only the mesh tools (plus Read/Write). Do not pass `--allowedTools` by hand any more.
- Per-run cap: `--max-budget-usd` up to 6 (the runner refuses more).
- **Shell probe**: `python3 -I ../run.py --probe-shell --claude claude --model claude-sonnet-5-5 --execute --max-budget-usd 0.05` with
  `MESH_AB_APPROVED_RUNS=1` runs ONE turn that must execute `python3 -c 'print(6*7)' | tr 4 9 && echo probe-end` through the Bash tool with the flags of
  the real arm A and exits 0 only when the tool result is not an error and holds `92`. Without `--execute` it prints the command (dry). Expected cost
  0.02 to 0.05 USD. It was **not run** in this ticket (no paid call); the pipeline logic is tested on synthetic transcripts (`test_run.py`).

## Budget (total 100 USD, about 2 USD already spent on the k8s pilot; no run is made here)
Per-run means below are assumptions to replace by the first measured rows (the k8s pilot averaged 0.33 USD per run on far smaller tasks).
| slice | runs | assumed mean | expected | worst case at the 6 USD cap |
|---|---|---|---|---|
| M, 6 tasks x 1 rep | 6 | 0.05 | 0.3 | 36 (never reached: no tools) |
| probe | 1 | 0.03 | 0.03 | 0.05 |
| pilot A/F/T, 6 tasks x 1 rep | 18 | A 1.5, F 1.5, T 1.0 | 24 | 108 |
| full A/F/T, 6 tasks x 3 reps | 54 | A 1.5, F 1.5, T 1.0 | 72 | 324 |
| 5 tasks (one dropped by M) x 3 reps | 45 | same | 60 | 270 |
The cap bounds a single run, not the campaign: the lead stops after the pilot slice, reads the mean cost per arm, and sets the number of reps so
that spent + remaining expected <= 100 USD (full A/F/T needs a mean of at most 1.5 USD per run to fit with M and the probe).

## Second pass (independent) and reconciliation
`~/bench-truth-eda/second-pass-eda/prompts.json` holds the six prompts as the agents see them (answer format included) and nothing else. Give it to an
agent that has the workspace but not `expected/`, `truth/`, `DERIVATION.md` or the scouts; compare its sets with `expected/` row by row, read the source for
every difference, and move rows that stay in dispute to `expected/<ID>.ignored.txt` before any paid run.

## Run (dry run only here)
```bash
python3 -I test_tasks.py && python3 -I tasks.py selftest && python3 -I ../test_run.py        # nothing spent
python3 -I tasks.py prepare ~/bench-big/ws-eda
/usr/bin/time -l python3 -I warm.py --binary ~/bench-big/mesh-mcp-29271d5 --workspace ~/bench-big/ws-eda --home ~/bench-big/warm-home-eda   # cold index time, output discarded
python3 -I ../run.py --tasks ~/bench-big/ws-eda/meta/tasks.json --arms A F T M --reps 3 --results ~/bench-results/eda/results.jsonl \
  --exclude-claude-md "$HOME/.claude/**" --mesh-binary ~/bench-big/mesh-mcp-29271d5 --mesh-config UNUSED_EACH_TASK_HAS_ITS_OWN \
  --warm-home ~/bench-big/warm-home-eda --model claude-sonnet-5-5 --max-budget-usd 6 --reset-worktree     # dry run: no --execute
```

## Limits
- Both TS projects and saleor are public: M measures it. Answers are exact names at this commit, which lowers (not removes) the memory effect.
- The first pass is name-based static analysis plus reading, not a type-checked call graph; see `DERIVATION.md` for the known gaps. The second pass exists for them.
- The prompts' last sentence is followed, in arms F and T, by the runner's `FORCED` sentence (the give-up rule is still in the prompt).
- The agent's unrestricted shell can read the checker; `outside_paths` records any such path and the row is invalid. Keep `expected/` and the results file out of the workspace and its parent.
- Not done here: the cold/warm index timing (`warm.py` is written, not run), the second pass, any paid run, the shell probe.
