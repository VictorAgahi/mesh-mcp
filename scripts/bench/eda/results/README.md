# Kept benchmark runs

- `truth2-90/`, `truth2-801/`: 54 repositories on the corrected truth (the reference, see `scripts/golden/REFERENCE.md`).
- `celery-fix/`: 54 repositories after the Celery fix, older truth.
- `T30/` and `p9base-T20-depth24-recipes/`: sources of `docs/eda-support-matrix.md`.
- `recipes-dev3/`: the three recipes of `CONFIG.md`.

Every other run named in `FRESH.md`, `RESULTS.md` or `docs/` is readable at tag `pre-cleanup`:
`git show pre-cleanup:scripts/bench/eda/results/<label>/<repo>.json`.
