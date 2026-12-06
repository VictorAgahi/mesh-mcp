# Frozen reference measures (before the step 0 cleanup)

Tree: tag `pre-cleanup` (6ffb4c7). Release criteria are derived from these figures.

## Golden event corpus (fixtures)

Re-run on 2026-12-02, macOS: `make verify TARGET=<name>`, two byte-identical runs.

| hash | tp | fp | fn | chains in order |
| :-- | --: | --: | --: | --: |
| `f957e7c3bd72` | 352 | 1 | 14 | 36/40 |

## `trace_flow` response size, same 40 chains

Re-run on 2026-12-02, macOS: `python3 scripts/golden/response_sizes.py <release mesh-mcp>`, two identical runs.

| total bytes | median | max |
| --: | --: | --: |
| 70955 | 1702 | 3834 |

## Zero-config recall, unseen repositories (production sites)

Not re-run: read from the committed run `scripts/bench/eda/results/truth2-90/` (2026-12-01, corrected scanner).
saleor is excluded from the applications because it was read to fix Celery.

| group | repos with truth | sites | recall | median per repo | repos at 0 |
| :-- | --: | --: | --: | --: | --: |
| fresh-1 (applications), without saleor | 9 | 117/314 | 37.3% | 72.7% | 4 |
| fresh-2 (libraries and examples) | 12 | 423/807 | 52.4% | 56.0% | 0 |

The application distribution is split (zero or almost everything): read all three figures, never the median alone.
The corrected scanner rules were found by reading mesh-mcp's output, so they favour it where it already reads an idiom
(`results/FRESH.md`).
