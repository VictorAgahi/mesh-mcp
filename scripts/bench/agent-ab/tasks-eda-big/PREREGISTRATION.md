# tasks-eda-big: what is fixed before any run (2026-12-03)

Protocol: `~/.claude/plans/v9-DECISIVE-TEST.md` (Amendments 1 and 2). Frozen binary `~/bench-big/mesh-mcp-29271d5` (p9/base
29271d5). Blind rule: no mesh-mcp output was run or read to choose a task, a rule or a truth row.

## How the six tasks were chosen
The question families come from the two scout reports (`~/bench-truth-eda/scout-saleor.md`, `scout-ts.md`, written from source with
plain scripts, no graph tool) and from the lead's brief: saleor Q5, Q1, Q4, Q2 become E1, E2, E3, E4 (E1 = who stops sending
ORDER_UPDATED, expressed as "entry points from which `WebhookPlugin.order_updated` can run"); novu Q1 becomes E5; vendure V1
becomes E6. The scouts had already derived rough sizes; the choice was made on question kind (blast radius, forward fan-out, long
chain, feeders of a queue), not on any tool result. Rejected: saleor Q3/Q3r (beat tasks, low-confidence rows), Q6 (grep-friendly
control, high memorisation), Q7 (5 rows); novu Q2-Q4, vendure V2-V4 (overlaps or code outside the question's repository).
Every candidate kept: its truth was made unambiguous (rows that cannot be, are in `expected/<ID>.ignored.txt`).

## Rules fixed now
- One workspace for every task and arm: `run/eda/{saleor,novu,vendure}` at the pinned commits (tasks.json and the mesh config in `meta/`, outside the agent's cwd and its parent), full trees, one commit each with a
  fixed identity and date, agent-instruction files removed (`AGENTS.md`, `CLAUDE.md`, `.cursor/`, `.claude/`, `.agents/`, ...;
  counts printed by `prepare`), mesh config roots = the three repositories. `tasks.py prepare` asserts each commit hash.
- Prompts name no tool or mechanism; each says "statically reachable, any branch, any configuration", gives the exact answer-line
  format with this commit's names and ends with "If you cannot find everything, still write your best answer." No ordering
  question. `tasks.py selftest` enforces it, and bans product words.
- Score = F1 of the answer rows against `expected/<ID>.txt`, after dropping rows listed in `<ID>.ignored.txt` from the answer
  (a debatable row is neither rewarded nor penalised). Case, backticks, bullets and blank runs are ignored. `ok` = F1 >= 0.95.
- Arms: A (shell, no mesh), F (mesh offered and named, shell), T (mesh only, no Bash/Grep/Glob/Agent), M (no tools: memory).
  All arms with Bash get an unrestricted shell (`run.py --shell unrestricted`, Amendment 2.3). Per-run cap up to 6 USD (the runner
  refuses more). Model `claude-sonnet-5-5`, 3 reps for A/F/T, 1 rep for M.
- Memorisation control: a task whose mean F1(M) >= 0.5 is dropped from the pooled criterion and reported separately.
- A T row is valid only if mesh-mcp loaded and >= 1 mesh call happened (index pre-warmed, cold time reported); an invalid T row is
  rerun once, then scored 0 for T. An M row is valid only with tool_calls == 0. A row that reads `expected/`, the task directory
  or the second-pass files is invalid (`outside_paths`).
- Kill criterion, pooled and per task, "not robust" rule, and the meaning of a WIN: unchanged from the protocol (Amendment 1 items 6-7).
- Truth: first pass by the ticket-85 worker (`DERIVATION.md`), second pass by another agent from `~/bench-truth-eda/second-pass-eda/prompts.json`
  alone, then reconciled in the source. Rows that stay in dispute move to `ignored` before any paid run.
