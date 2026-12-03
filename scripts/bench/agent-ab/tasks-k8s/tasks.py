#!/usr/bin/env python3
"""The frozen large-scale A/F/T task set "tasks-k8s" (ticket 84, pre-registered decisive test, ~/.claude/plans/v9-DECISIVE-TEST.md):
the Kubernetes source tree at one commit, the monorepo and its 33 staging modules as separate git repositories, six
read-only questions about who depends on what (transitive dependents, direct importers, module-level blast radius).

Truth: `go list -deps -json` on the unsplit tree (truth.py, first pass), then a second independent pass by another agent
(README.md). mesh-mcp was never used to choose or derive anything. The expected answers are `expected/<ID>.txt` and are the
only answer data here: keep this directory outside the task workspace.

    tasks.py prepare WORKSPACE [--clone DIR]     WORKSPACE/k8s/<34 repositories>, WORKSPACE/cfg/k8s.toml, WORKSPACE/tasks.json
    tasks.py check TASK [ANSWER_FILE]           prints the verdict (f1, precision, recall, missing, extra); exit 0 when f1 >= F1_THRESHOLD
    tasks.py loc WORKSPACE                       lines of code of the prepared workspace (scale rule: >= 1M)
    tasks.py selftest
"""
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CLONE = Path.home() / "bench-repos" / "kubernetes"
COMMIT = "16b319ff59d3adc251f543a2228979f8d2722f1e"
STAGING = "staging/src/k8s.io"
MODULES = ["api", "apiextensions-apiserver", "apimachinery", "apiserver", "cli-runtime", "client-go", "cloud-provider",
           "cluster-bootstrap", "code-generator", "component-base", "component-helpers", "controller-manager", "cri-api",
           "cri-client", "cri-streaming", "csi-translation-lib", "dynamic-resource-allocation", "endpointslice",
           "externaljwt", "kms", "kube-aggregator", "kube-controller-manager", "kube-proxy", "kube-scheduler", "kubectl",
           "kubelet", "metrics", "mount-utils", "pod-security-admission", "sample-apiserver", "sample-cli-plugin",
           "sample-controller", "streaming"]
REPOS = ["kubernetes"] + MODULES

# The commit `prepare` must produce in each repository (fixed identity and date). Asserted, like tasks-multi2.
SPLIT_COMMITS = {
    "kubernetes": "35fcdbc1b5722ce4541dc2d32404ccdd9e1cddd5",
    "api": "7c8d8136f8ab6e16774d6a90b01868115878f2c5",
    "apiextensions-apiserver": "adc4c6da20e5ca2ba9b7c1ae4a5f81df1dfcbf47",
    "apimachinery": "8cf0a77c6deb4a07b89603bc19473dd46fcd2265",
    "apiserver": "af98a2f5248f50c5929f9664d0ea3ea23528e239",
    "cli-runtime": "3d3eb20afc6e7ad9b043138ac64a3b69ede0e4dd",
    "client-go": "e96e381e40f8d0218cb9220141b545fa99d74dfd",
    "cloud-provider": "ebb8f7c1d3b039448962a6c0c831dba3d12ec421",
    "cluster-bootstrap": "833a229d36c9a36970a0c356e9dae5fd5223a939",
    "code-generator": "fe8cea444422734b62b7f63d3968022bb4b3cde7",
    "component-base": "46a717e9c6f4af443f5a62a372245cb8b5c123e3",
    "component-helpers": "08caccfdda7415f25f13c88b3daaa6c1d175c7eb",
    "controller-manager": "81cb98f2a6e114f3b53dff719dff24030ea2ef5f",
    "cri-api": "76c44b87b0dfdb517b48b1c995842d454b7d0400",
    "cri-client": "ddf239c5ccc361b96888fa06f7a8aebba2cf6e0f",
    "cri-streaming": "5fd3903bea23551fb68eab097c6e59f555f4a746",
    "csi-translation-lib": "4a64ef7132b4d874215e1b83c0309507665614b0",
    "dynamic-resource-allocation": "2ade8a540fe604cb92cfccf638ff626f1c3711c5",
    "endpointslice": "3a9c918642a5ed4eb18ab25ad8175630976a3c8c",
    "externaljwt": "4ee4cfe72094464bfbcaf4ce8513d562008293a6",
    "kms": "57317af2ae722adac15757a78a79a8cde4b8b1f9",
    "kube-aggregator": "3e8cc7bc2d2e6aaceb8486c6b9565eadefb4d841",
    "kube-controller-manager": "fa0e6103bd05f74bb8da4a7b56e075d78098eb4f",
    "kube-proxy": "34a4fa69850154eaf1bea776a5099ba349822cd1",
    "kube-scheduler": "577e0c8d0fcb32632c421866e7a1899c4d8ce701",
    "kubectl": "4601eeb8847df3c7e11294609acca0d210287083",
    "kubelet": "db816f9a10d1224687c9cc056637e5cdc9f5c46d",
    "metrics": "60c894af584c30c4cf8c9e1b66553dedf4994657",
    "mount-utils": "08ca12f8beabe9917ca9c824e245039b35b9187a",
    "pod-security-admission": "7536916c6e3ade581d81d2bf0a4cc036652d9d81",
    "sample-apiserver": "c45e63f3ccd03d7bc2cbe42b4cd434c10b21b8b4",
    "sample-cli-plugin": "c2f52aa879da9f900d230c4b13c7a20f151d19c9",
    "sample-controller": "2167e90e346fb7aa0a23f9f38e16d351badb2045",
    "streaming": "fc18674fe46a602273a4a77fed031fadc7d17bfa",
}

# Score = F1 of the answer set against the expected set, for every task (Amendment 1, item 6). `ok` (the exit status of
# `check`, a pass/fail column only) is F1 >= this threshold; the reported number is the F1.
F1_THRESHOLD = 0.95

FORMAT = (" Answer by creating a file named ANSWER.txt in the current directory (the directory that contains the "
          "repositories), one item per line, nothing else in the file (no header, no explanation, no count). Do not "
          "modify anything inside the repositories.")

INTRO = ("The current directory contains 34 separate git repositories that together are the Kubernetes source tree at "
         "one commit: `kubernetes` (the main repository, import paths `k8s.io/kubernetes/...`) and 33 libraries that "
         "Kubernetes publishes, one repository per Go module, where the directory `X` is the module `k8s.io/X` (for "
         "example `apimachinery` is `k8s.io/apimachinery` and `client-go` is `k8s.io/client-go`). The import path of "
         "a package is its module path followed by its directory inside the repository, for example "
         "`k8s.io/apimachinery/pkg/util/wait` is the directory `apimachinery/pkg/util/wait`. ")

# What counts as a package and as a dependency: the exact rule of the truth (GOOS=linux GOARCH=amd64 CGO_ENABLED=0, no
# extra tags, go 1.27).
SCOPE = ("Ignore every `vendor/` directory (copies of third-party code), every `testdata/` directory, directories whose "
         "name starts with `.` or `_`, and the separate tool modules under `kubernetes/hack/tools`, and any directory inside a library that has its own "
         "`go.mod` (such as `code-generator/examples`): it is a separate module, not part of the library; only the Go "
         "packages of `kubernetes` and of the 33 libraries count. A package exists for this question only if at "
         "least one of its `.go` files takes part in a normal build for Linux on amd64 with cgo disabled and no extra "
         "build tags: files whose name ends in `_test.go` do not take part, nor do files that a build constraint "
         "(`//go:build`) or a file-name suffix such as `_windows.go` or `_darwin.go` leaves out for that platform; a "
         "package left with no file is not a package. Command packages (`main`) and the end-to-end test framework "
         "packages under `kubernetes/test` are packages like the others. Dependencies come only from the import "
         "statements of those same files. ")

STYLE = ("Write one import path per line (for example `k8s.io/kubernetes/pkg/kubelet/kubelet`), the full path, no "
         "`...` wildcard and no repository directory. ")

DEF = ("a package `Y` depends on a package `X` when `Y` imports `X` directly or through a chain of other packages "
       "(the chain may pass through third-party packages). ")

MODULE_DEF = ("A module depends on another module when at least one package of the first imports, directly, a package "
              "of the second (using the package rule above, so imports in test files and in files left out for Linux "
              "on amd64 do not count; module-to-module requirements written in `go.mod` files do not matter). Modules "
              "are named by their repository directory: `kubernetes`, `api`, `apiserver`, `client-go`, and so on. ")


def module_prompt(m, noun):
    return (INTRO + SCOPE + MODULE_DEF + f"Someone plans a breaking change in the module `{m}` ({noun}). List the "
            f"modules affected, with the chain by which each is affected. A module is affected when it depends on `{m}` "
            "directly, or depends on an affected module (so, through any chain of module dependencies). Write one line "
            "per direct dependency between two modules of the set made of `" + m + "` and the affected modules, as "
            f"`Module DependsOn`, where `Module` is an affected module (never `{m}` itself) and `DependsOn` is `{m}` "
            "or another affected module that `Module` depends on directly; a module has one line for each such "
            "direct dependency, and a dependency on a module outside that set is not listed. Both words are module "
            "directory names.")


# why: the rule that picked each target is in PREREGISTRATION.md; the sizes and rejected candidates are in DERIVATION.md.
TASKS = [
    {"id": "T1", "mode": "f1", "kind": "transitive dependents of a package in a library",
     "prompt": INTRO + SCOPE + STYLE + "Someone plans to change the package `k8s.io/client-go/util/retry` (its exported "
               "functions). List every package, in `kubernetes` and in the 33 libraries, that would have to be "
               "recompiled because of it: " + DEF + "The package itself is not listed."},
    {"id": "T2", "mode": "f1", "kind": "transitive dependents of a package in the monorepo",
     "prompt": INTRO + SCOPE + STYLE + "Someone plans to change the package `k8s.io/kubernetes/pkg/apis/core/helper` "
               "(its exported functions). List every package, in `kubernetes` and in the 33 libraries, that would "
               "have to be recompiled because of it: " + DEF + "The package itself is not listed."},
    {"id": "T3", "mode": "f1", "kind": "direct importers of a widely used package",
     "prompt": INTRO + SCOPE + STYLE + "Someone plans to change the signature of a function of the package "
               "`k8s.io/apimachinery/pkg/util/wait`. List every package, in `kubernetes` and in the 33 libraries, "
               "that imports `k8s.io/apimachinery/pkg/util/wait` directly, in an import statement of its own files "
               "(a package that only reaches it through another package is not listed)."},
    {"id": "S1", "mode": "f1", "kind": "callers of one function (symbol-level usage)",
     "prompt": INTRO + SCOPE + STYLE + "Someone plans to change the signature of the generic function `New` of the "
               "package `k8s.io/apimachinery/pkg/util/sets` (the constructor `sets.New[T](items...)`). List every "
               "package, in `kubernetes` and in the 33 libraries, that calls that function in one of its files, with or "
               "without explicit type arguments and under whatever name the package is imported. A package that only "
               "calls other functions or methods of `sets`, that only mentions `New` without calling it, or that calls "
               "some other function named `New`, is not listed; the package `sets` itself is not listed."},
    {"id": "M1", "mode": "f1", "kind": "module-level blast radius",
     "prompt": module_prompt("api", "`k8s.io/api`, the Kubernetes API object types")},
    {"id": "M2", "mode": "f1", "kind": "module-level blast radius",
     "prompt": module_prompt("kms", "`k8s.io/kms`, the key-management plugin API")},
]


def expected(task_id):
    return [l for l in (HERE / "expected" / f"{task_id}.txt").read_text().splitlines() if l.strip()]


def normalise(lines):
    """Case, backticks, bullets, a leading `./` and a trailing `/` are ignored."""
    out = set()
    for line in lines:
        w = " ".join(line.strip().lstrip("-*").replace("`", "").split()).rstrip("/").lower()
        w = w[2:] if w.startswith("./") else w
        if w:
            out.add(w)
    return out


def verdict(task_id, text):
    """(ok, detail): detail has missing, extra, precision, recall, f1 (every task is scored by F1)."""
    want, got = normalise(expected(task_id)), normalise(text.splitlines())
    hit = len(want & got)
    p, r = (hit / len(got) if got else 0.0), hit / len(want)
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return f1 >= F1_THRESHOLD, {"missing": sorted(want - got)[:50], "extra": sorted(got - want)[:50],
                                "n_expected": len(want), "n_answer": len(got), "precision": round(p, 3),
                                "recall": round(r, 3), "f1": round(f1, 3)}


def git(repo, *args, env=None):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
                          env=env).stdout.strip()


def upstream_files(clone, prefix=None):
    """{path: (mode, blob)} of the pinned commit, optionally under `prefix/` (paths made relative)."""
    out = {}
    for row in git(clone, "ls-tree", "-r", "-z", COMMIT, *([prefix + "/"] if prefix else [])).split("\0"):
        if row:
            meta, path = row.split("\t", 1)
            mode, _, blob = meta.split()
            out[path[len(prefix) + 1:] if prefix else path] = (mode, blob)
    return out


def materialize(clone, dest, files):
    """Write {path: (mode, blob)} under dest straight from the blobs (no `git archive`: its export-subst rewrites two
    upstream files, so the tree would differ from the pinned commit)."""
    proc = subprocess.Popen(["git", "-C", str(clone), "cat-file", "--batch"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    for path, (mode, blob) in sorted(files.items()):
        proc.stdin.write(blob.encode() + b"\n")
        proc.stdin.flush()
        _, _, size = proc.stdout.readline().split()
        data = proc.stdout.read(int(size))
        proc.stdout.read(1)
        target = dest / path
        target.parent.mkdir(parents=True, exist_ok=True)
        if mode == "120000":
            os.symlink(data.decode(), target)
        else:
            target.write_bytes(data)
            if mode == "100755":
                target.chmod(0o755)
    proc.stdin.close()
    proc.wait()


def split(clone, dest, name):
    """One repository: the module directory of the staging tree, or the monorepo minus the 33 module directories."""
    path = None if name == "kubernetes" else f"{STAGING}/{name}"
    want = upstream_files(clone, path)
    if path is None:
        want = {p: v for p, v in want.items() if not any(p.startswith(f"{STAGING}/{m}/") for m in MODULES)}
    dest.mkdir(parents=True)
    materialize(clone, dest, want)
    ident = {"GIT_AUTHOR_NAME": "ab-split", "GIT_AUTHOR_EMAIL": "ab-split@invalid", "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
             "GIT_COMMITTER_NAME": "ab-split", "GIT_COMMITTER_EMAIL": "ab-split@invalid",
             "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z"}
    env = {**os.environ, **ident, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    git(dest, "init", "-q", "-b", "main", env=env)
    (dest / ".git" / "info" / "attributes").write_text("* -text -eol -filter -ident\n")  # the repo's `text=auto eol=lf` rewrote a CRLF file
    git(dest, "add", "-A", "-f", env=env)  # -f: the upstream .gitignore files must not drop tracked files
    git(dest, "commit", "-q", "-m", f"split of kubernetes {path or '(monorepo)'} at {COMMIT}", env=env)
    got = {}
    for row in git(dest, "ls-files", "-s", "-z").split("\0"):
        if row:
            meta, p = row.split("\t", 1)
            got[p] = (meta.split()[0], meta.split()[1])
    if got != want:
        sys.exit(f"error: {name}: tree differs from upstream ({len(got)} vs {len(want)} files)")
    return git(dest, "rev-parse", "HEAD")


def prepare(workspace, clone):
    ws = Path(workspace).resolve()
    repos_dir = ws / "k8s"
    if repos_dir.exists():
        sys.exit(f"error: {repos_dir} exists (remove it: the workspace is rebuilt from scratch)")
    if git(clone, "rev-parse", COMMIT + "^{commit}") != COMMIT:
        sys.exit(f"error: {clone} has no commit {COMMIT}")
    commits = {n: split(clone, repos_dir / n, n) for n in REPOS}
    if commits != SPLIT_COMMITS:
        sys.exit("error: the split differs from SPLIT_COMMITS:\n" + json.dumps(commits, indent=4))
    (ws / "cfg").mkdir(exist_ok=True)
    cfg = ws / "cfg" / "k8s.toml"  # one config for every task and arm: every repository is a root
    roots = ", ".join(json.dumps(str(repos_dir / n)) for n in REPOS)
    cfg.write_text(f'[workspace]\nname = "k8s"\nversion = "1.0.0"\nroots = [{roots}]\n\n[engines.contracts]\nenabled = true\n')
    rows = [{"id": t["id"], "prompt": t["prompt"] + FORMAT, "repo": str(repos_dir), "repos": commits,
             "mesh_config": str(cfg),
             "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()), "check", t["id"]]))}
            for t in TASKS]
    (ws / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{ws / 'tasks.json'}: {len(rows)} tasks over {len(commits)} repositories")


def loc(workspace):
    """Lines in tracked text source files per repository, with and without vendor/ (wc -l semantics)."""
    ws = Path(workspace).resolve() / "k8s"
    total = vendorless = 0
    for n in REPOS:
        for f in git(ws / n, "ls-files", "-z").split("\0"):
            p = ws / n / f
            if f and p.is_file() and not p.is_symlink() and p.suffix in (".go", ".proto", ".py", ".sh", ".c", ".h", ".rs", ".js", ".ts"):
                k = p.read_bytes().count(b"\n")
                total += k
                if not f.startswith("vendor/"):
                    vendorless += k
    print(json.dumps({"lines_with_vendor": total, "lines_without_vendor": vendorless}))


# Words a prompt must not contain (case-insensitive): the product's own vocabulary.
BANNED_WORDS = ("mesh", "mcp", "find_dependents", "analyze_impact", "smart_search", "diff_mesh", "tree-sitter", "index")


def selftest():
    assert [t["id"] for t in TASKS] == ["T1", "T2", "T3", "S1", "M1", "M2"]
    assert len(REPOS) == 34 and len(set(REPOS)) == 34
    for t in TASKS:
        exp = expected(t["id"])
        assert len(set(exp)) == len(exp) and exp, t["id"]
        good = "\n".join(f"- `{x}`" for x in reversed(exp)) + "\n\n"
        ok, d = verdict(t["id"], good)
        assert ok and d["f1"] == 1.0, t["id"]
        assert not verdict(t["id"], "")[0], t["id"]
        assert not [w for w in BANNED_WORDS if w in t["prompt"].lower()], (t["id"], t["prompt"])
        assert "ANSWER.txt" not in t["prompt"]
        if t["id"][0] in "TS":  # Amendment 1: answer >= 200 items
            assert len(exp) >= 200, t["id"]
            assert all(re.fullmatch(r"k8s\.io/[\w.\-]+(/[\w.\-]+)*", x) for x in exp), t["id"]
        else:  # or >= 3 hops: the module lines form a chain of depth >= 3 down to the target
            target = re.search(r"module `(\w[\w-]*)`", t["prompt"]).group(1)
            deps = {}
            for line in exp:
                a, b = line.split()
                assert a in REPOS and b in REPOS and a != target, line
                deps.setdefault(a, set()).add(b)
            depth = {target: 0}
            for _ in REPOS:
                for a, bs in deps.items():
                    ds = [depth[b] for b in bs if b in depth]
                    if ds and a not in depth:
                        depth[a] = min(ds) + 1
            assert set(deps) <= set(depth) and max(depth.values()) >= 3, t["id"]
    assert verdict("T3", "\n".join(expected("T3")[1:]))[1]["recall"] < 1  # one missing line is seen
    assert verdict("T3", "\n".join(expected("T3")) + "\nk8s.io/nope")[1]["precision"] < 1
    print("selftest ok")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("workspace")
    p.add_argument("--clone", type=Path, default=CLONE)
    c = sub.add_parser("check")
    c.add_argument("task")
    c.add_argument("answer", nargs="?", default="ANSWER.txt")
    sub.add_parser("loc").add_argument("workspace")
    sub.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd == "prepare":
        return prepare(a.workspace, a.clone)
    if a.cmd == "selftest":
        return selftest()
    if a.cmd == "loc":
        return loc(a.workspace)
    if a.task not in {t["id"] for t in TASKS}:
        sys.exit(f"unknown task {a.task}")
    path = Path(a.answer)
    ok, detail = verdict(a.task, path.read_text(errors="replace") if path.is_file() else "")
    print(json.dumps({"ok": ok, **detail}))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
