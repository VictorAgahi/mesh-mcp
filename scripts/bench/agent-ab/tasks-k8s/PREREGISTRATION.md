# tasks-k8s: target selection, written BEFORE any answer size was computed (2026-12-03)

Blind rule: targets are chosen by what a contributor would plausibly change, never by what mesh-mcp finds. No mesh-mcp
output was read. Answer sizes are computed only after this file is committed (see `git log` order of this directory).

## Mechanical selection rule

Slots are filled in order T1, T2, T3 (package tasks), then M1, M2 (module tasks). Within a slot, candidates are tried in the
listed order; the first one that meets the rule is kept, the others are logged as rejected in `DERIVATION.md` with their
measured size. A package or module is used at most once across slots. Rules (fixed now):

- Package tasks (T1-T3): kept iff 200 <= answer size <= 1200 (>= 200 is Amendment 1; the upper bound only keeps the answer
  writable in one file; a larger answer is rejected as unanswerable by a single agent, not as too easy).
- Module tasks (M1, M2): kept iff some dependent module is >= 3 hops from M in the module graph (Amendment 1, the
  "3 hops" arm of the scale rule), and the module is a plausible subject of a release / blast-radius question.

## Slots and candidates (with the reason each is plausible)

T1 transitive dependents of a package in a staging module ("every non-test package that would need recompiling if X changed"):
1. `k8s.io/apimachinery/pkg/util/wait` - backoff and poll helpers; a contributor changes backoff semantics.
2. `k8s.io/client-go/util/workqueue` - controller work queue; rate-limiter changes.
3. `k8s.io/client-go/util/retry` - retry-on-conflict helper.
4. `k8s.io/apimachinery/pkg/util/intstr` - IntOrString type used by API types.
5. `k8s.io/apiserver/pkg/storage` - storage interface used by registries.
6. `k8s.io/client-go/tools/cache` - informer cache; the most plausible change but probably too large.

T2 transitive dependents of a package inside the monorepo:
1. `k8s.io/kubernetes/pkg/kubelet/container` - container runtime interface types of the kubelet.
2. `k8s.io/kubernetes/pkg/scheduler/framework` - scheduler framework types used by every plugin.
3. `k8s.io/kubernetes/pkg/volume/util` - volume helper functions.
4. `k8s.io/kubernetes/pkg/controller` - shared controller helpers (pod control, expectations).
5. `k8s.io/kubernetes/pkg/apis/core/helper` - helpers on internal core types.

T3 direct importers ("every non-test package that imports X directly", X widely used):
1. `k8s.io/apimachinery/pkg/util/wait`
2. `k8s.io/client-go/util/workqueue`
3. `k8s.io/client-go/tools/record` - event recorder; signature change.
4. `k8s.io/apimachinery/pkg/util/sets`
5. `k8s.io/utils/ptr` (vendored third-party, widely used)
6. `k8s.io/apimachinery/pkg/api/errors`

M1/M2 module-level blast radius ("which modules depend, directly or not, on module M, with the chain"), tried in order:
`k8s.io/apiserver`, `k8s.io/component-base`, `k8s.io/kubectl`, `k8s.io/cli-runtime`, `k8s.io/apiextensions-apiserver`,
`k8s.io/cloud-provider`, `k8s.io/controller-manager`, `k8s.io/kubelet`, `k8s.io/component-helpers`.
(M1 is the first that meets the rule, M2 the next.)

Optional symbol task (S1) is attempted only after T1-T3, M1, M2 are fixed; its candidate is fixed here too:
function `Until` of `k8s.io/apimachinery/pkg/util/wait` (callers of one exported function, resolved with go/types), else
`wait.PollUntilContextTimeout`; if the package is already used by T1 or T3 the symbol task still applies (different question).

## Fixed definitions

GOOS=linux GOARCH=amd64 CGO_ENABLED=0, default tags, go 1.27.4, `GOFLAGS=-mod=vendor`. Non-test package: at least one built
`.go` file not ending in `_test.go`. vendor/ and testdata/ ignored. Nested modules (a library directory with its own `go.mod`, e.g. `code-generator/examples`) are outside the library (the `./staging/src/k8s.io/<m>/...` pattern never entered them; the prompt sentence saying so was added after review, 2026-12-03, expected answers unchanged). Edges: imports of those files only.

## Extension 1 (written after the first answer sizes, still before any mesh-mcp action)

The first `truth.py sizes` run (go list only) showed that none of the nine pre-registered modules has a dependent 3 hops away
in the module graph (largest shortest distance: 2), so the "3 hops" arm could not be met by the list. Rather than relax the
rule (3 hops stays) the candidate list is extended, in this order, by the modules a contributor changes most visibly:
`k8s.io/api` (core API types), `k8s.io/kms` (KMS plugin API), `k8s.io/streaming` (extracted streaming library). M1 and M2
are then the first two modules of the whole list that meet the unchanged rule. The package slots T1-T3 are unchanged: their
rejected candidates (sizes outside 200..1200) are logged in `DERIVATION.md`.

## Extension 2: symbol task S1 (written before any symbol count; the sizes of T1-T3, M1, M2 were already known)

The optional symbol-level task ("every package that calls function F of package P", truth by go/types, see `symuse/`). Candidates
in order, kept iff the number of calling packages is >= 200 (the 3-hop arm does not apply to a one-hop question):
1. `wait.Until` of `k8s.io/apimachinery/pkg/util/wait` (the long-standing loop helper; the symbol named in the first draft of this file)
2. `wait.PollUntilContextTimeout` of the same package
3. `runtime.HandleError` of `k8s.io/apimachinery/pkg/util/runtime` (crash/error handler used by every controller)
4. `apierrors.IsNotFound` of `k8s.io/apimachinery/pkg/api/errors`
5. `sets.New` of `k8s.io/apimachinery/pkg/util/sets`
A "call" is a call expression whose callee resolves (go/types) to the function, in a non-test file of a package of the
universe other than the package that defines it; a reference that is not called does not count.
