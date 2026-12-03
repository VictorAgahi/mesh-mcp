# Tool-alone check (protocol step 3), published before any paid run

Run 2026-12-03 with the frozen binary `~/bench-big/mesh-mcp-29271d5` (p9/base `29271d5`), workspace `~/bench-big/ws-k8s`,
a copy of the warm cache. `tool_check.py` calls only `find_dependents` (granularity `file`, all pages) and writes the answer a
reader copying the rows would write (method in its docstring). No task, prompt or expected answer was changed after it.

| task | expected | default: lines | recall | precision | **F1** | `include_tests` + drop `*_test.go`: lines | recall | precision | **F1** | calls |
| :-- | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: |
| T1 | 264 | 366 | 0.583 | 0.421 | **0.489** | 528 | 0.985 | 0.492 | **0.657** | 541 |
| T2 | 544 | 462 | 0.665 | 0.784 | **0.720** | 622 | 0.866 | 0.757 | **0.808** | 164 |
| T3 | 282 | 209 | 0.709 | 0.957 | **0.815** | 286 | 0.982 | 0.969 | **0.975** | 4 |
| S1 | 204 | 257 | 0.725 | 0.576 | **0.642** | 303 | 0.843 | 0.568 | **0.679** | 4 |
| M1 | 91 | 90 | 0.967 | 0.978 | **0.972** | 91 | 0.978 | 0.978 | **0.978** | 95 |
| M2 | 22 | 21 | 0.955 | 1.0 | **0.977** | 22 | 1.0 | 1.0 | **1.0** | 1 |

Every call answers in milliseconds on the warm index (whole closure of T1: 541 calls, 0.6 s). The variant discarded 2
heuristic (substring fallback) answers.

Causes seen in the missing and extra items (samples read, not a full classification):
- **Missing, default mode**: packages in directories the tool treats as test-only (`testing/`, `test/`, `test/e2e`,
  `test/integration`). They are ordinary packages for these questions; asking with `include_tests` recovers them (T3 0.709 ->
  0.982 recall).
- **Extra, all modes**: files excluded on linux/amd64 (`winstats`, `winkernel`, `_windows.go`; the tool does not evaluate build
  constraints), packages of nested Go modules (`code-generator/examples/...`), and in the closures (T1, T2) the target
  matching subpaths: querying a package also returns importers of its sub-packages, so each hop adds non-dependents (T1
  precision 0.49).
- **S1**: the tool has no call-level query; the derived answer is the importers of `sets` (upper bound of the callers).

Reading for the run: the tool alone is near-exact on module-level questions (M1, M2) and on direct importers once tests are
included (T3); it over-reports transitive closures (T1, T2) and cannot answer S1 by itself. Arm T's score depends on whether the
agent passes `include_tests` and filters the closure. Nothing here is fixed before the run (anti-overfit rule).
