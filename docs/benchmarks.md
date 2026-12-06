# Benchmarks and measurement harnesses

This page lists the tools the repository uses to measure MeshMCP and how to run them. It does not
repeat results: every published figure lives, with its method and limits, in
[`quality.md`](quality.md). If a number is not there, it has not been measured.

Rules followed by a measurement:

- release build (`cargo build --release -p mesh-server`, or `--workspace` when `meshd` is needed);
- isolated `HOME` and a private `MESH_SOCKET_PATH`, so a run never talks to the user's own
  `meshd` or reuses its cache;
- the platform, the corpus (pinned commit or fixed seed) and the exact command are written next
  to the result, and a before/after pair is measured on the same machine in the same session.

---

## 1. Harnesses

| What | Harness | Gate | Results |
| :--- | :--- | :--- | :--- |
| gRPC edge precision/recall on real projects | `scripts/golden/fetch.sh` (pinned corpus in `scripts/golden/repos.txt`), `scripts/golden/score.py <repo>`, ground truth in `tests/golden/*.expected.yaml` | `.github/workflows/golden.yml`, every PR, `ubuntu-latest`, fails under 1.0/1.0 | `quality.md`, section 6 |
| Index determinism | `scripts/determinism.sh` (5 sequential + 8 concurrent runs per workspace, one fingerprint required) | `ci.yml` "Determinism Gate", `ubuntu-latest`; macOS runs weekly and non-blocking in `platforms.yml` | `quality.md`, section 6 (pass or fail gate) |
| Boot, peak RSS, `smart_search` p50/p95, reload latency | `scripts/bench/gen_synthetic.py <dir> <files> [--services N]` + `scripts/bench/scale_bench.py <dir> <config> --budget-json scripts/bench/budgets.json` | `nightly-bench.yml`, daily, `ubuntu-latest`, 5,000 files, 8 roots | nightly budgets; no figure published |
| Size tiers: boot, peak RSS, search p50/p95, reload at 50,000 and 200,000 files, plain and contract mix, median of 3 cold runs | `scripts/bench/tier_bench.py --files N [--contracts] --runs 3 --budget-json scripts/bench/budgets-50k.json` (budgets: `budgets-50k.json`, `budgets-200k.json`, one section per platform) | `nightly-bench.yml`, job `scale-bench-50k`, daily, `ubuntu-latest` (the 200k tier is manual) | nightly budgets; no figure published |
| Event extraction recall against a cold regex truth, per stack | `scripts/bench/eda/` (`scan_truth`, `compare`, `support_matrix`) on `scripts/bench/eda/corpus.json` | none | `quality.md`, section 5; `eda-support-matrix.md` |
| Parse cache growth over a simulated work week | `scripts/bench/cache_growth.py` | none | no figure published |
| Reload behaviour during a large `git checkout` | `scripts/test_git_storm.sh` | none (exits non-zero on a violation) | no figure published |
| YAML / Markdown peak memory per file | `scripts/bench/gen_yaml_md_corpus.py` + `scripts/bench/yaml_md_peak.py` (macOS `/usr/bin/time -l`), probe `crates/mesh-server/examples/parse_peak.rs` | none | no figure published |
| `smart_search` page size | `scripts/bench/search_payload.py` on the golden corpora | none | no figure published |
| `analyze_impact` latency on the fixture | `crates/mesh-server/tests/impact_matrix.rs` | `cargo test` (asserts < 100 ms) | no figure published |
| Functional smoke test on large public repos | `scripts/bench/bench.sh` (clones `scripts/bench/repos.txt`) | none | not used for numeric budgets |
| Micro-benchmarks (decapitation, graph queries, audit write, Markdown formatting) | `cargo bench -p mesh-server` (`crates/mesh-server/benches/real_benchmarks.rs`, custom `main`, warm-up then timed iterations) | none | not published; compare before/after on one machine |

---

## 2. Running the main ones

```bash
cargo build --release -p mesh-server

# Golden corpus (clones into ~/.cache/mesh-golden)
scripts/golden/fetch.sh
PATH="$PWD/target/release:$PATH" scripts/golden/score.py online-boutique

# Determinism
scripts/determinism.sh

# 5k synthetic scale bench, same as the nightly `scale-bench` job.
# Generate the corpus outside this repository: a corpus under a git-ignored path
# (such as target/) is never watched, and the reload probe then reports None.
python3 scripts/bench/gen_synthetic.py /tmp/mesh-synth-5k 5000 --services 8
(builtin cd /tmp/mesh-synth-5k && "$OLDPWD/target/release/mesh-mcp" init --auto)
MESH_MCP_BIN=target/release/mesh-mcp python3 scripts/bench/scale_bench.py \
  /tmp/mesh-synth-5k /tmp/mesh-synth-5k/.agents/mesh-mcp.toml \
  --queries 30 --budget-json scripts/bench/budgets.json

# Size tier (50k contract mix, 3 cold runs), same as the nightly `scale-bench-50k` job.
# The contract-mix corpus is about 240 MB under /tmp.
MESH_MCP_BIN=target/release/mesh-mcp python3 scripts/bench/tier_bench.py --files 50000 --contracts \
  --runs 3 --propose --budget-json scripts/bench/budgets-50k.json

# smart_search page payload on the golden corpora
MESH_MCP_BIN=target/release/mesh-mcp python3 scripts/bench/search_payload.py --limit 20
```

The Python harnesses document their options under `--help`. Wall-clock results on a shared or busy machine are noisy; the
nightly budgets were set at 4–5x the CI-runner medians for that reason, and results should note the machine load
when it matters.

---

## 3. What is deliberately not claimed

- **Token, time or cost savings.** The agent benchmark (`quality.md`, section 2) found none on
  questions that name the job or the event; the harness is in
  [`scripts/bench/agent-ab/README.md`](../scripts/bench/agent-ab/README.md).
- **Comparisons with other tools.** No head-to-head benchmark against language servers or code
  search products has been run.
- **Results on your repository.** Synthetic corpora are reproducible but not representative of
  every layout. `mesh-mcp doctor`, `mesh-mcp stats` and the harnesses above can be run on your own
  workspace.

The open measurement gaps are listed in `quality.md`, section 8.
