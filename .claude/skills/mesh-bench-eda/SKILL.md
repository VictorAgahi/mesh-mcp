---
name: mesh-bench-eda
description: Event-driven benchmark tooling in scripts/bench/eda (scan_truth, compare, support_matrix, linked_topics, depth_sweep, recipes). Use to measure extraction recall against the cold regex truth or regenerate the support matrix.
---

# mesh-bench-eda

All under `scripts/bench/eda/` (python3, run with `python3 -I`). Clones live outside the tree: `~/bench-repos-eda/<name>`, pinned in `corpus.json`.
Never run against the user's meshd: the scripts use an isolated HOME. Use a release binary (`make verify` builds one) for real numbers.

| Script | What it does |
|---|---|
| `scan_truth.py corpus.json [repo ...] [--root DIR]` | regex scan, independent of mesh-mcp, writes `truth/<repo>.json` (sites: file, line, role, broker, literal name or null) |
| `compare.py --binary BIN --label L [--baseline results/OLD] [--fail-on-loss] [repo ...]` | runs `graph --format json` per repo, matches against truth one-to-one, prints recall, precision, lost and extra sites, saves `results/L/` |
| `support_matrix.py L [--recipes-label R] [--out docs/eda-support-matrix.md]` | generates the measured per-broker support table from `results/L/`; never edit that file by hand |
| `linked_topics.py L [--json]` | per literal topic: has producer and consumer in truth, and how many mesh-mcp reports with both ends |
| `depth_sweep.py --binary BIN --depths 10,24,100 name=/abs/path ...` | files, edges, wall time, peak RSS per crawl depth (needs `MESH_CRAWL_MAX_DEPTH` build or `--config-key`) |
| `recipes/*.toml` | regex-recipe configs passed with `compare.py --config-extra` to measure what a user-written recipe adds |

## Rules
- Dynamic names are null in the truth, never guessed. A pattern change is a truth change: regenerate and commit `truth/` in the same PR.
- A "mesh extra" may be a real site the regex missed: read `notes/<repo>.md` before calling it a false positive.
- Do not claim a number without a `results/<label>/` run behind it; docs claims must match `docs/eda-known-limits.md`.
- A data-only PR here (`scripts/bench/eda/**`, `docs/**`) skips the Rust CI jobs.
