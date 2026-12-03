# tasks-k8s: derivation of the expected answers

Source: kubernetes at `16b319ff59d3adc251f543a2228979f8d2722f1e` (`~/bench-repos/kubernetes`, read only). mesh-mcp was not used
for any choice or derivation (blind rule of the pre-registered test). Selection rule and candidate lists:
[`PREREGISTRATION.md`](PREREGISTRATION.md) (its git history shows it was committed before any size was computed; Extensions
1 and 2 were committed after the sizes they react to were known, from `go list` alone, and say so).

## Truth tree (outside the workspace)

`go list` needs a resolvable module graph (`go.work` plus `vendor/`), which the split workspace does not carry (the split
repositories have no `go.work`, and `kubernetes/go.work` points at directories that are no longer there). The truth is
therefore computed on the **unsplit** tree, which the agents never see:

```bash
mkdir -p ~/bench-truth-k8s/unsplit && git -C ~/bench-repos/kubernetes archive 16b319ff | tar -x -C ~/bench-truth-k8s/unsplit
export GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOFLAGS=-mod=vendor GOTOOLCHAIN=local   # go 1.27.4; go.work says 1.27.0
python3 -I truth.py ~/bench-truth-k8s/unsplit sizes                 # answer size of every candidate
python3 -I truth.py ~/bench-truth-k8s/unsplit derive expected       # T1, T2, T3, M1, M2
python3 -I truth.py ~/bench-truth-k8s/unsplit symbols expected      # S1 (go/types, minutes)
```

`truth.py` runs one `go -C UNSPLIT list -e -deps -json=ImportPath,Imports,GoFiles,CgoFiles,Dir,Standard,Module,Error ./... ./staging/src/k8s.io/<m>/...`
(33 module patterns; `./...` alone covers only the root module). Any `Error` aborts. The universe is the packages whose
`Dir` is under the tree but not under `vendor/`, with at least one `GoFiles` or `CgoFiles` entry: **2844 packages in 34
modules** (the monorepo plus 33 staging modules). `Imports` of a package lists only the imports of its non-test `GoFiles` that
the target platform builds, which is exactly the prompts' definition (`_test.go`, other-OS files, `//go:build ignore`,
cgo-disabled, `testdata/` and `vendor/` excluded). The module of a package is `go list`'s `Module.Path`; a module is
named by its directory in the workspace (`k8s.io/kube-scheduler` is `kube-scheduler`, the monorepo is `kubernetes`).
`git archive` is not used for the workspace itself (see below), only for this scratch tree, where its `export-subst` edits
of two data files do not matter. `hack/tools/*` (three separate modules not listed in `go.work`) are outside the universe,
as the prompts say.

| task | question | rule | answer |
| :-- | :-- | :-- | --: |
| T1 | packages to recompile if `k8s.io/client-go/util/retry` changed | reverse transitive closure of `Imports`, relays outside the universe (vendor) allowed, restricted to the universe, target excluded | 264 (max depth 7; 253 in `kubernetes`, 7 `cloud-provider`, 2 `kubectl`, 2 `client-go`) |
| T2 | same for `k8s.io/kubernetes/pkg/apis/core/helper` | same | 544 (max depth 7, all in `kubernetes`) |
| T3 | direct importers of `k8s.io/apimachinery/pkg/util/wait` | `Imports` contains the target | 282 (11 modules: 189 `kubernetes`, 38 `apiserver`, 14 `client-go`, 13 `apiextensions-apiserver`, 8 `cloud-provider`, ...) |
| S1 | packages calling `sets.New` of `k8s.io/apimachinery/pkg/util/sets` | go/types (`symuse/main.go`), see below | 204 |
| M1 | module blast radius of `api` | module edges: A -> B when a package of A imports a package of B (A != B, both in the universe); answer = every edge `A B` with A an affected module and B in `{api}` plus affected | 91 lines, 25 affected modules, max distance 3 |
| M2 | module blast radius of `kms` | same | 22 lines, 11 affected modules, max distance 3 |

Closure check: the same closures computed on universe-only edges (no relay through vendor) give 264 and 544, so no vendor
package sits on a path (the "may pass through third-party packages" wording of the prompts never changes an answer).

## Selection log (rejected candidates, measured with `go list`; rule: 200..1200 for package tasks)

| slot | candidate | size | verdict |
| :-- | :-- | --: | :-- |
| T1 | `k8s.io/apimachinery/pkg/util/wait` | 1295 | rejected (> 1200, unanswerable in one file) |
| T1 | `k8s.io/client-go/util/workqueue` | 1270 | rejected (> 1200) |
| T1 | `k8s.io/client-go/util/retry` | 264 | **kept** |
| T1 (not tried, slot filled) | `intstr` 2251, `apiserver/pkg/storage` 330, `client-go/tools/cache` 878 | | |
| T2 | `pkg/kubelet/container` | 80 | rejected (< 200) |
| T2 | `pkg/scheduler/framework` | 86 | rejected |
| T2 | `pkg/volume/util` | 129 | rejected |
| T2 | `pkg/controller` | 179 | rejected |
| T2 | `pkg/apis/core/helper` | 544 | **kept** |
| T3 | `k8s.io/apimachinery/pkg/util/wait` | 282 | **kept** (T1 did not use it) |
| T3 (not tried) | `workqueue` 90, `tools/record` 69, `sets` 347, `utils/ptr` 164, `api/errors` 311 | | |
| S1 | `wait.Until` | 49 | rejected (< 200) |
| S1 | `wait.PollUntilContextTimeout` | 80 | rejected |
| S1 | `runtime.HandleError` | 118 | rejected |
| S1 | `apierrors.IsNotFound` | 196 | rejected (4 short) |
| S1 | `sets.New` | 204 | **kept** |

Module candidates, (affected modules, largest shortest distance in the module graph, edge lines): `apiserver` 10/2/21,
`component-base` 16/2/42, `kubectl` 1/1/1, `cli-runtime` 3/1/4, `apiextensions-apiserver` 1/1/1, `cloud-provider` 2/1/3,
`controller-manager` 3/1/6, `kubelet` 3/2/5, `component-helpers` 6/2/12: all rejected (no dependent 3 hops away).
Extension 1: `api` 25/3/91 **kept as M1**, `kms` 11/3/22 **kept as M2**, `streaming` 29/3/124 (not needed). The module
tasks are small answers (22 and 91 lines) that pass the scale rule through the 3-hop arm only; the pooled criterion should
read them as "multi-hop", not "large".

## S1 (symbol level)

`symuse/main.go` loads the union of the direct importers of the five candidate packages (766 packages) with
`golang.org/x/tools/go/packages` (`LoadAllSyntax`, vendored; type-checked from source because the vendored export-data
reader predates this Go release), `Tests: false`, `GOOS=linux GOARCH=amd64 CGO_ENABLED=0`. A hit is a `*ast.CallExpr` whose
callee, after removing parentheses and type-argument index expressions, resolves through `TypesInfo.Uses` to a `*types.Func`
without receiver, with the package path and name of a candidate, in a package other than the defining one. Counts per
candidate over that load: `sets.New` 204, `IsNotFound` 196, `HandleError` 118, `PollUntilContextTimeout` 80, `Until` 49. No
package had a load error. Not a regex: a method called `New` of another package, a variable shadowing the import alias, or a
renamed import cannot produce a hit. A call inside a generic body or through a function value assigned from `sets.New` is not
a call of the function by name and is not a hit (stated in the prompt).

## The workspace

`tasks.py prepare WS` writes every blob of the pinned commit with `git cat-file --batch` (not `git archive`, whose
`export-subst` rewrites `hack/lib/version.sh`), one directory per repository, `git init`, one commit with author and committer
`ab-split <ab-split@invalid>` at `2000-01-01T00:00:00Z`, and an `info/attributes` of `* -text -eol -filter -ident` (the repo's own
`text=auto eol=lf` rewrote one CRLF README). The staged `(mode, blob)` list of each repository is asserted equal to the
upstream `git ls-tree -r` of the module directory (or of the whole tree minus the 33 module directories for `kubernetes`), and
the commit id is asserted equal to `SPLIT_COMMITS` (rebuilt twice, identical). The workspace is 446 MB. Shipped: `vendor/` (the
agents must ignore it; the prompts say so), `hack/tools`, `staging/publishing/rules.yaml` and the `go.mod` of each module (they
describe module dependencies approximately: `go.mod` requirements include test-only and transitive entries, `rules.yaml` the
publishing rules; an agent may use them as a first guide for M1 and M2, the truth is the import edges).
`kubernetes/go.work` is shipped unchanged and lists directories that no longer exist.

## Not independent of the build tags

The truth counts only files built for linux/amd64 with cgo off. A reader of raw sources must evaluate `//go:build` lines and
file-name suffixes to match it; the prompts state the rule and a result that loses recall on other-OS-only importers is a
property of the question, not a defect of the truth. No second variant (all tags) was computed.

Second pass: not written here. An independent agent derives every answer from the prompts alone (README.md); compare with
`python3 tasks.py check TASK THEIR_FILE`.

## Review notes (2026-12-03)

- Nested modules: `staging/src/k8s.io/code-generator/examples` has its own `go.mod` (`module k8s.io/code-generator/examples`), so
  the `./staging/src/k8s.io/<m>/...` pattern never listed it. The prompts did not say so; one sentence was added to SCOPE
  after review (expected answers unchanged). Counting it would add 5 packages to T3 and `code-generator api`,
  `code-generator client-go` to M1; T1, T2, S1, M2 are the same either way.
- `truth.py` builds `symuse` for the host even when GOOS/GOARCH are exported as above, and removes `hack/zz-symuse` afterwards.

