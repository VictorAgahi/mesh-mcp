#!/usr/bin/env python3
"""First-pass truth of tasks-k8s, from `go list` only (no mesh-mcp, no regex over sources).

    python3 -I truth.py UNSPLIT sizes            # answer size of every pre-registered candidate (PREREGISTRATION.md)
    python3 -I truth.py UNSPLIT derive OUTDIR    # write the expected answer files of T1-T3, M1, M2
    python3 -I truth.py UNSPLIT symbols OUTDIR   # S1: callers of one function, go/types (symuse/main.go), minutes

UNSPLIT is `git archive 16b319ff` of kubernetes extracted in a scratch directory (outside the task workspace): `go list`
needs the module graph (go.work plus vendor/), which the split workspace does not carry.
"""
import collections
import json
import os
import subprocess
import sys

ENV = {"GOOS": "linux", "GOARCH": "amd64", "CGO_ENABLED": "0", "GOFLAGS": "-mod=vendor", "GOTOOLCHAIN": "local"}
FIELDS = "ImportPath,Imports,GoFiles,CgoFiles,Dir,Standard,Module,Error"


def load(unsplit):
    """({import path: {imports, module}} for the universe, universe set). Universe: non-vendor packages of the workspace
    modules with at least one built non-test file."""
    root = os.path.realpath(unsplit)
    mods = sorted(os.listdir(f"{root}/staging/src/k8s.io"))
    pats = ["./..."] + [f"./staging/src/k8s.io/{m}/..." for m in mods]
    out = subprocess.run(["go", "-C", root, "list", "-e", "-deps", f"-json={FIELDS}", *pats], capture_output=True,
                         text=True, env={**os.environ, **ENV}, check=True).stdout
    dec, i, pk = json.JSONDecoder(), 0, {}
    while i < len(out):
        if out[i].isspace():
            i += 1
            continue
        o, i = dec.raw_decode(out, i)
        pk[o["ImportPath"]] = o
    errs = [p for p, o in pk.items() if o.get("Error")]
    assert not errs, errs[:5]
    uni = {p for p, o in pk.items() if not o.get("Standard") and o.get("Module")
           and os.path.realpath(o["Dir"]).startswith(root + os.sep) and "/vendor/" not in o["Dir"][len(root):] + "/"
           and (o.get("GoFiles") or o.get("CgoFiles"))}
    return pk, uni


def module_of(pk, p):
    return pk[p]["Module"]["Path"]


def dependents(pk, uni, target):
    """Transitive reverse closure of `target` through imports of non-test files (any package, vendor included as a
    relay), restricted to the universe, target excluded; with the BFS depth of each."""
    rev = collections.defaultdict(set)
    for p, o in pk.items():
        for q in o.get("Imports") or []:
            rev[q].add(p)
    depth, frontier = {target: 0}, [target]
    while frontier:
        nxt = []
        for p in frontier:
            for r in rev[p]:
                if r not in depth:
                    depth[r] = depth[p] + 1
                    nxt.append(r)
        frontier = nxt
    return {p: d for p, d in depth.items() if p in uni and p != target}


def direct(pk, uni, target):
    return sorted(p for p in uni if target in (pk[p].get("Imports") or []))


def module_edges(pk, uni):
    e = set()
    for p in uni:
        for q in pk[p].get("Imports") or []:
            if q in uni and module_of(pk, p) != module_of(pk, q):
                e.add((module_of(pk, p), module_of(pk, q)))
    return e


def module_closure(edges, m):
    """{module: shortest hop count to m} for every module that reaches m, and the edges inside {m} + dependents."""
    rev = collections.defaultdict(set)
    for a, b in edges:
        rev[b].add(a)
    dist, frontier = {m: 0}, [m]
    while frontier:
        nxt = []
        for x in frontier:
            for r in rev[x]:
                if r not in dist:
                    dist[r] = dist[x] + 1
                    nxt.append(r)
        frontier = nxt
    inside = sorted((a, b) for a, b in edges if a in dist and b in dist and a != m)
    return dist, inside


def short(mod):
    return mod.removeprefix("k8s.io/")


T1 = ["k8s.io/apimachinery/pkg/util/wait", "k8s.io/client-go/util/workqueue", "k8s.io/client-go/util/retry",
      "k8s.io/apimachinery/pkg/util/intstr", "k8s.io/apiserver/pkg/storage", "k8s.io/client-go/tools/cache"]
T2 = ["k8s.io/kubernetes/pkg/kubelet/container", "k8s.io/kubernetes/pkg/scheduler/framework",
      "k8s.io/kubernetes/pkg/volume/util", "k8s.io/kubernetes/pkg/controller", "k8s.io/kubernetes/pkg/apis/core/helper"]
T3 = ["k8s.io/apimachinery/pkg/util/wait", "k8s.io/client-go/util/workqueue", "k8s.io/client-go/tools/record",
      "k8s.io/apimachinery/pkg/util/sets", "k8s.io/utils/ptr", "k8s.io/apimachinery/pkg/api/errors"]
MODS = ["apiserver", "component-base", "kubectl", "cli-runtime", "apiextensions-apiserver", "cloud-provider",
        "controller-manager", "kubelet", "component-helpers", "api", "kms", "streaming"]  # last three: Extension 1
LOW, HIGH = 200, 1200


def pick(sizes, taken):
    """First candidate in listed order inside [LOW, HIGH] and not used by an earlier slot (PREREGISTRATION.md)."""
    return next((c for c, n in sizes if c not in taken and LOW <= n <= HIGH), None)


def sizes(pk, uni):
    s = {"T1": [(c, len(dependents(pk, uni, c))) for c in T1], "T2": [(c, len(dependents(pk, uni, c))) for c in T2],
         "T3": [(c, len(direct(pk, uni, c))) for c in T3]}
    edges = module_edges(pk, uni)
    s["M"] = []
    for m in MODS:
        dist, inside = module_closure(edges, "k8s.io/" + m)
        s["M"].append((m, len(dist) - 1, max(dist.values()), len(inside)))
    return s


def derive(pk, uni, out):
    """Apply the PREREGISTRATION.md rule and write expected/<ID>.txt; returns the selection log."""
    os.makedirs(out, exist_ok=True)
    sz = sizes(pk, uni)
    taken, log = set(), {}
    for slot in ("T1", "T2", "T3"):
        c = pick(sz[slot], taken)
        taken.add(c)
        log[slot] = {"chosen": c, "sizes": sz[slot]}
        if slot == "T3":
            lines = direct(pk, uni, c)
        else:
            lines = sorted(dependents(pk, uni, c))
        open(f"{out}/{slot}.txt", "w").write("\n".join(lines) + "\n")
    edges = module_edges(pk, uni)
    ok = [m for m in MODS if (lambda d: max(d.values()) >= 3)(module_closure(edges, "k8s.io/" + m)[0])]
    log["M"] = {"sizes": sz["M"], "kept": ok[:2]}
    for slot, m in zip(("M1", "M2"), ok):
        dist, inside = module_closure(edges, "k8s.io/" + m)
        log[slot] = {"chosen": m, "modules": len(dist) - 1, "edges": len(inside), "max_hops": max(dist.values())}
        open(f"{out}/{slot}.txt", "w").write("\n".join(f"{short(a)} {short(b)}" for a, b in inside) + "\n")
    return log


S1 = [("k8s.io/apimachinery/pkg/util/wait", "Until"), ("k8s.io/apimachinery/pkg/util/wait", "PollUntilContextTimeout"),
      ("k8s.io/apimachinery/pkg/util/runtime", "HandleError"), ("k8s.io/apimachinery/pkg/api/errors", "IsNotFound"),
      ("k8s.io/apimachinery/pkg/util/sets", "New")]  # Extension 2 of PREREGISTRATION.md
S_MIN = 200


def callers(pk, uni, unsplit):
    """{(package, function): sorted calling packages} for every S1 candidate, by go/types (symuse/main.go built inside the
    unsplit tree: it needs the vendored x/tools). The packages are loaded once, as the union of the direct importers."""
    root = os.path.realpath(unsplit)
    os.makedirs(f"{root}/hack/zz-symuse", exist_ok=True)
    subprocess.run(["cp", os.path.join(os.path.dirname(os.path.abspath(__file__)), "symuse", "main.go"),
                    f"{root}/hack/zz-symuse/main.go"], check=True)
    exe = f"{root}/hack/zz-symuse/symuse.bin"
    subprocess.run(["go", "-C", root, "build", "-o", exe, "./hack/zz-symuse"], check=True,
                   env={**{k: v for k, v in os.environ.items() if k not in ("GOOS", "GOARCH", "CGO_ENABLED")},
                        "GOFLAGS": "-mod=vendor"})  # host GOOS: the tool itself must run here
    imp = sorted({i for p, _ in S1 for i in direct(pk, uni, p)})
    out = subprocess.run([exe, ",".join(f"{p}:{f}" for p, f in S1), *imp], cwd=root, capture_output=True, text=True,
                         env={**os.environ, **ENV}, check=True).stdout
    res = collections.defaultdict(set)
    subprocess.run(["rm", "-rf", f"{root}/hack/zz-symuse"], check=True)  # else a rerun's universe counts it
    for line in out.splitlines():
        key, pkg = line.split()
        res[tuple(key.split(":"))].add(pkg)
    return {k: sorted(v) for k, v in res.items()}


def main():
    unsplit, cmd = sys.argv[1], sys.argv[2]
    pk, uni = load(unsplit)
    print(f"universe {len(uni)} packages, {len({module_of(pk, p) for p in uni})} modules")
    if cmd == "sizes":
        for k, v in sizes(pk, uni).items():
            print(k, *v, sep="\n  ")
    elif cmd == "symbols":  # S1: needs the Go tool and minutes; writes expected/S1.txt
        res = callers(pk, uni, unsplit)
        sz = [((f"{p}.{f}"), len(res.get((p, f), []))) for p, f in S1]
        pick_ = next(((p, f) for p, f in S1 if len(res.get((p, f), [])) >= S_MIN), None)
        print(json.dumps({"sizes": sz, "chosen": pick_}, indent=1))
        if pick_:
            open(f"{sys.argv[3]}/S1.txt", "w").write("\n".join(res[pick_]) + "\n")
    else:
        print(json.dumps(derive(pk, uni, sys.argv[3]), indent=1))


if __name__ == "__main__":
    main()
