# Event-driven benchmark corpus: cold ground truth

Frozen reference data for comparing mesh-mcp versions on real event-driven repositories.

- `corpus.json`: the repositories (URL, pinned SHA, kind). Clones live outside the tree (default `~/bench-repos-eda/<name>`).
- `scan_truth.py` + `patterns_*.py`: regex scan, independent of mesh-mcp. One pattern row per library idiom.
- `truth/<repo>.json`: every site found (file, line, role, broker, literal name or null, test flag, pattern id),
  totals, distinct literal names, tree facts (files deeper than the crawler's default depth of 10).
- `notes/<repo>.md`: what a human verified (sample precision, independent recall check, known blind spots).
- `compare.py`: runs a mesh-mcp binary on each repo and diffs it against `truth/` (recall, precision, lost and gained sites).

The 16 repositories added before 2026-12-01 have no `split` and count as `dev`: fixes have been made while reading them.
Split rule for a new batch, fixed before cloning: order its repository URLs by SHA-256, the first third (rounded up) is `held-out`.

Rules: dynamic names are stored as null, never guessed. The truth is a regex scan, not an oracle: `notes/` says how far
it was checked. A pattern change is a truth change: regenerate and commit `truth/` in the same PR.

    python3 scan_truth.py corpus.json [repo ...] [--root ~/bench-repos-eda]

## Adding a repository

Add its row to `corpus.json` (name, url, pinned sha, kind, optional `alias` and `sparse` directories, `split`: `dev` or
`held-out`). Decide `split` before reading any of its code. Then:

    python3 bench_repo.py <name> [--binary <mesh-mcp> --label <run>]

It sparse-clones at the pinned SHA (no hooks, links or submodules; nothing in the clone is run), rescans the truth,
writes `work/<name>.sample.md` (25 sites to judge yes/no) and `work/<name>.unmatched.md` (messaging-looking code that no
truth pattern matched, clustered; wider than the patterns on purpose), and a `notes/<name>.md` skeleton. `work/` is not
committed: the verdicts go in the notes. A held-out repository is validated (is the truth right?) but never read to fix
mesh-mcp.

`test_tools.py` is the self-check of these scripts.
