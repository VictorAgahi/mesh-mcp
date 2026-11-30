# Event-driven benchmark corpus: cold ground truth

Frozen reference data for comparing mesh-mcp versions on real event-driven repositories.

- `corpus.json`: the repositories (URL, pinned SHA, kind). Clones live outside the tree (default `~/bench-repos-eda/<name>`).
- `scan_truth.py` + `patterns_*.py`: regex scan, independent of mesh-mcp. One pattern row per library idiom.
- `truth/<repo>.json`: every site found (file, line, role, broker, literal name or null, test flag, pattern id),
  totals, distinct literal names, tree facts (files deeper than the crawler's default depth of 10).
- `notes/<repo>.md`: what a human verified (sample precision, independent recall check, known blind spots).
- `compare.py`: runs a mesh-mcp binary on each repo and diffs it against `truth/` (recall, precision, lost and gained sites).

Rules: dynamic names are stored as null, never guessed. The truth is a regex scan, not an oracle: `notes/` says how far
it was checked. A pattern change is a truth change: regenerate and commit `truth/` in the same PR.

    python3 scan_truth.py corpus.json [repo ...] [--root ~/bench-repos-eda]
