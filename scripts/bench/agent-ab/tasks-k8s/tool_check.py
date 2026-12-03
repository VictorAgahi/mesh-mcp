#!/usr/bin/env python3
"""Free check, no agent and no API call: what does mesh-mcp alone reconstruct of each tasks-k8s answer? Run once with
the frozen binary and published BEFORE any paid run (protocol step 3); information only, nothing is changed after it.

    python3 -I tool_check.py --binary ~/bench-big/mesh-mcp-29271d5 --workspace ~/bench-big/ws-k8s \
        --warm-home ~/bench-big/warm-home [--json OUT]

Only `find_dependents` (granularity `file`, tests left out, every page) is called; its rows are turned into the answer a
reader copying them would write: a dependent file's directory is the package (module path + directory), files under
`vendor/`, `testdata/`, `.`/`_` directories and `kubernetes/hack/tools` are dropped as the prompts say, and an answer
marked heuristic (the substring fallback) is discarded.
- T3: the direct dependents of the package.  S1: the direct dependents of `sets` (the tool has no call-level query).
- T1, T2: the closure, querying every package found until nothing new appears (what an agent on the tool would do).
- M1, M2: the same closure at module level (target `k8s.io/<module>`), one `Module DependsOn` line per module edge seen.
"""
import argparse
import json
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[2] / "golden"))
import score_events as se  # noqa: E402
import tasks  # noqa: E402

FILE = re.compile(r"^- \*\*File\*\*: `([^`]+?):\d+(?:-\d+)?`", re.M)
MORE = re.compile(r"More: `offset: (\d+)`")


def module_path(repo):
    return f"k8s.io/{repo}"


class Tool:
    def __init__(self, session, root, include_tests=False):
        self.s, self.root, self.calls, self.heuristic, self.cache = session, root, 0, 0, {}
        self.include_tests = include_tests

    def dependent_files(self, target):
        """(repo, rel_path) of every non-test dependent file, all pages."""
        if target in self.cache:
            return self.cache[target]
        out, offset = set(), 0
        while True:
            text = self.s.call("find_dependents", {"target": target, "granularity": "file", "limit": 200,
                                                   "offset": offset, "include_tests": self.include_tests})
            self.calls += 1
            if "heuristic" in text.lower().split("---")[0]:
                self.heuristic += 1
                break
            for f in FILE.findall(text):
                rel = Path(f).relative_to(self.root)
                out.add((rel.parts[0], Path(*rel.parts[1:])))
            m = MORE.search(text)
            if not m:
                break
            offset = int(m.group(1))
        self.cache[target] = out
        return out

    def dependent_packages(self, target):
        pkgs = set()
        for repo, rel in self.dependent_files(target):
            if rel.name.endswith("_test.go"):  # with include_tests the reader drops test files by name
                continue
            d = rel.parent
            if any(p in ("vendor", "testdata") or p[:1] in (".", "_") for p in d.parts):
                continue
            if repo == "kubernetes" and d.parts[:2] == ("hack", "tools"):
                continue
            pkgs.add(module_path(repo) + ("/" + d.as_posix() if d.parts else ""))
        pkgs.discard(target)
        return pkgs


def closure(tool, target):
    seen, todo = set(), [target]
    while todo:
        for p in tool.dependent_packages(todo.pop()):
            if p not in seen:
                seen.add(p)
                todo.append(p)
    seen.discard(target)
    return seen


def module_of(pkg):
    return pkg.split("/")[1]


def module_edges(tool, m):
    affected, todo, edges = set(), [m], set()
    while todo:
        cur = todo.pop()
        for mod in {module_of(p) for p in tool.dependent_packages(module_path(cur))} - {cur}:
            if mod != m:
                edges.add((mod, cur))
                if mod not in affected:
                    affected.add(mod)
                    todo.append(mod)
    return [f"{a} {b}" for a, b in sorted(edges)]


ANSWERS = {
    "T1": lambda t: sorted(closure(t, "k8s.io/client-go/util/retry")),
    "T2": lambda t: sorted(closure(t, "k8s.io/kubernetes/pkg/apis/core/helper")),
    "T3": lambda t: sorted(t.dependent_packages("k8s.io/apimachinery/pkg/util/wait")),
    "S1": lambda t: sorted(t.dependent_packages("k8s.io/apimachinery/pkg/util/sets")),
    "M1": lambda t: module_edges(t, "api"),
    "M2": lambda t: module_edges(t, "kms"),
}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True, type=Path)
    ap.add_argument("--workspace", required=True, type=Path)
    ap.add_argument("--warm-home", required=True, type=Path)
    ap.add_argument("--json", type=Path)
    ap.add_argument("--include-tests", action="store_true",
                    help="variant: ask with include_tests (the tool's test-only directories such as testing/ and test/ "
                         "are packages for these questions) and drop *_test.go files by name")
    ap.add_argument("--answers", type=Path, help="directory to write each derived answer as TASK.txt")
    a = ap.parse_args()
    se.CALL_TIMEOUT_S = 600.0
    report = {}
    with tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp) / "h"
        shutil.copytree(a.warm_home, home)  # a copy: the shared warm cache is never written to
        env = se.isolated_env(home)
        root = (a.workspace / "k8s").resolve()
        session = se.McpSession(a.binary, a.workspace / "cfg" / "k8s.toml", root, env)
        try:
            tool = Tool(session, root, a.include_tests)
            for tid, derive in ANSWERS.items():
                c0, t0 = tool.calls, time.monotonic()
                answer = derive(tool)
                _, d = tasks.verdict(tid, "\n".join(answer))
                report[tid] = {"expected": d["n_expected"], "tool_lines": d["n_answer"],
                               "found": round(d["recall"] * d["n_expected"]), "precision": d["precision"],
                               "recall": d["recall"], "f1": d["f1"], "calls": tool.calls - c0,
                               "seconds": round(time.monotonic() - t0, 1)}
                print(tid, json.dumps(report[tid]), flush=True)
                if a.answers:
                    a.answers.mkdir(parents=True, exist_ok=True)
                    (a.answers / f"{tid}.txt").write_text("\n".join(answer) + "\n")
            report["heuristic_answers_discarded"] = tool.heuristic
        finally:
            session.close()
    print("heuristic_answers_discarded", report["heuristic_answers_discarded"])
    if a.json:
        a.json.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
