#!/usr/bin/env python3
"""The frozen A/F/H "change an event" task set "tasks-change" (ticket 86): two code-change tasks over the split workspaces
of tasks-multi2. The agent edits files; the score is how many of the required places it changed correctly.

    tasks.py prepare WORKSPACE [--source MULTI2_WS]   copy the multi2 split repositories, mesh configs, tasks.json
    tasks.py check TASK [--workspace DIR]             score the working tree of the task's repositories (exit 0 = every site)
    tasks.py context TASK --binary B --workspace WS   write context/<TASK>.txt, the text arm H gets (run AFTER the truth is frozen)
    tasks.py selftest [--workspace WS]                static checks; with a workspace also applies the reference change to a copy

Truth: the sites in `expected/<TASK>.json` were derived from the source by reading it (README.md, DERIVATION), checked
against tasks-multi2's expected lines, before any mesh-mcp output was generated. The checker reads files, never a model.
Keep this file outside the task repositories: it holds the answers.
"""
import argparse
import time
import importlib.util
import json
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXPECTED = HERE / "expected"
CONTEXT = HERE / "context"
DEFAULT_SOURCE = Path.home() / "bench-ws" / "multi2" / "ws"

# The split repositories and their frozen commits are tasks-multi2's (one source of truth); loaded by path, not by name.
_spec = importlib.util.spec_from_file_location("tasks_multi2", HERE.parent / "tasks-multi2" / "tasks.py")
multi2 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(multi2)
SPLIT_COMMITS = multi2.SPLIT_COMMITS

ARTIFACT_DIRS = {"obj", "bin", "target", ".vs", ".gradle", "node_modules"}  # build output is not an edit

TAIL = (" Edit the files in place; do not commit anything. If you cannot do everything, still make the changes you can.")

INTRO_MM = ("The current directory contains the separate git repositories of one meetings-management application: "
            "each directory is one repository, either a business module (Administration, Meetings, Payments, "
            "Registrations, UserAccess) or the shared BuildingBlocks library. The modules react to each other's "
            "business events. ")

INTRO_DR = ("The current directory contains the separate git repositories of one restaurant-ordering application "
            "built on event sourcing: drestaurant-core-api (the shared API classes: commands, events and value "
            "objects of every context), the context libraries drestaurant-order, drestaurant-courier, "
            "drestaurant-customer, drestaurant-restaurant and drestaurant-accounting, and "
            "drestaurant-microservices-rest (the deployable application, with the read-model side of each "
            "service). ")

TASKS = [
    {"id": "CH-MM", "system": "mmddd", "expected": "CH-MM.json",
     "prompt": INTRO_MM + "Change request: the event NewUserRegisteredIntegrationEvent, which the Registrations module "
               "announces to the other modules, has a property `Login`. Rename it to `Username` (the matching "
               "constructor parameter too) and update every place in the application that has to change so that the "
               "code stays correct. Only this property of this event changes: do not rename `Login` on anything else "
               "(domain events, commands, entities, DTOs, database columns, tests)." + TAIL},
    {"id": "CH-DR", "system": "drestaurant", "expected": "CH-DR.json",
     "prompt": INTRO_DR + "Change request: the event RestaurantOrderCreatedEvent has a property `restaurantOrderId`. "
               "Rename it to `orderId` and update every place in the application that has to change so that the "
               "application keeps working at run time, not only compiling. Only this property of this event changes: "
               "do not rename `restaurantOrderId` on anything else (commands, queries, other events, local "
               "variables, tests)." + TAIL},
]
BY_ID = {t["id"]: t for t in TASKS}


def load_truth(task_id):
    return json.loads((EXPECTED / BY_ID[task_id]["expected"]).read_text())


def git(repo, *args, check=True):
    p = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=check)
    return p.stdout


def _is_artifact(path):
    return bool(ARTIFACT_DIRS & set(Path(path).parts))


def touched(repo):
    """Repository-relative paths changed or created in the working tree, build output excluded."""
    out = []
    for line in git(repo, "status", "--porcelain", "-uall", "-z").split("\0"):
        if len(line) > 3:
            path = line[3:]
            if not _is_artifact(path):
                out.append(path)
    return sorted(set(out))


def site_verdict(repo, site):
    """(ok, why) for one required site: the file changed, every `must` regex matches, no `must_not` regex matches."""
    path = Path(repo) / site["repo"] / site["path"]
    if not path.is_file():
        return False, "file missing"
    if not git(Path(repo) / site["repo"], "diff", "HEAD", "--", site["path"]).strip():
        return False, "unchanged"
    text = path.read_text(encoding="utf-8", errors="replace")
    for pat in site["must"]:
        if not re.search(pat, text, re.M):
            return False, f"missing {pat}"
    for pat in site["must_not"]:
        if re.search(pat, text, re.M):
            return False, f"still has {pat}"
    return True, "ok"


def changed_lines(repo, path):
    """The added and removed lines of one file against HEAD."""
    return [l[1:] for l in git(repo, "diff", "-U0", "HEAD", "--", path).splitlines()
            if l[:1] in "+-" and not l.startswith(("+++", "---"))]


def score(truth, workspace):
    """The result of `check`: recall over required sites (main score), precision of touched files, extras, decoy damage."""
    ws = Path(workspace)
    sites, required = {}, set()
    for s in truth["sites"]:
        ok, why = site_verdict(ws, s)
        sites[f"{s['repo']}/{s['path']}"] = {"ok": ok, "why": why}
        required.add((s["repo"], s["path"]))
    touched_files = [(r, p) for r in sorted(truth["repos"]) if (ws / r).is_dir() for p in touched(ws / r)]
    extras = [f"{r}/{p}" for r, p in touched_files if (r, p) not in required]
    decoy = re.compile(truth["decoy"])
    damaged = [e for e in extras if any(decoy.search(l) for l in changed_lines(ws / e.split("/", 1)[0], e.split("/", 1)[1]))]
    hit = sum(v["ok"] for v in sites.values())
    on_required = len(touched_files) - len(extras)
    return {"ok": hit == len(sites) and not damaged, "recall": round(hit / len(sites), 3), "sites_ok": hit, "sites": len(sites),
            "precision": round(on_required / len(touched_files), 3) if touched_files else None,
            "touched": [f"{r}/{p}" for r, p in touched_files], "missed": [k for k, v in sites.items() if not v["ok"]],
            "why": {k: v["why"] for k, v in sites.items() if not v["ok"]}, "extras": extras, "decoy_damaged": damaged}


def apply_reference(truth, workspace):
    """The reference change (truth["reference"]): literal substitutions, each of which must hit. Used by selftest only."""
    for r in truth["reference"]:
        path = Path(workspace) / r["repo"] / r["path"]
        text = path.read_text(encoding="utf-8")
        for old, new in r["subs"]:
            if old not in text:
                raise ValueError(f"{r['repo']}/{r['path']}: {old!r} not found")
            text = text.replace(old, new)
        path.write_text(text, encoding="utf-8")


def prepare(workspace, source):
    ws, source = Path(workspace).resolve(), Path(source).resolve()
    if (ws / "run").exists() or (ws / "meta").exists():
        sys.exit(f"error: {ws} has run/ or meta/ (remove it: the workspace is rebuilt from scratch)")
    for system, commits in SPLIT_COMMITS.items():
        for name, commit in commits.items():
            src, dest = source / system / name, ws / "run" / system / name
            if not (src / ".git").exists():
                sys.exit(f"error: {src} is not a repository (prepare the multi2 workspace first: tasks-multi2/tasks.py prepare)")
            dest.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "clone", "-q", "--no-hardlinks", str(src), str(dest)], check=True)
            subprocess.run(["git", "-C", str(dest), "checkout", "-q", "--detach", commit], check=True)  # not the source's working tree
            if git(dest, "rev-parse", "HEAD").strip() != commit:
                sys.exit(f"error: {dest} is not at {commit}")
            git(dest, "checkout", "-q", "-B", "main")
            git(dest, "remote", "remove", "origin")  # no path back to the source workspace
    meta = ws / "meta"
    meta.mkdir()
    rows = []
    for t in TASKS:
        repos_dir = ws / "run" / t["system"]
        roots = ", ".join(json.dumps(str(repos_dir / n)) for n in sorted(SPLIT_COMMITS[t["system"]]))
        cfg = meta / f"{t['id'].lower()}.toml"
        cfg.write_text(f'[workspace]\nname = "{t["id"].lower()}"\nversion = "1.0.0"\nroots = [{roots}]\n\n'
                       "[engines.contracts]\nenabled = true\n")
        row = {"id": t["id"], "prompt": t["prompt"], "repo": str(repos_dir), "repos": SPLIT_COMMITS[t["system"]],
               "mesh_config": str(cfg),
               "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()), "check", t["id"]]))}
        if (CONTEXT / f"{t['id']}.txt").is_file():
            row["context"] = (CONTEXT / f"{t['id']}.txt").read_text()
        rows.append(row)
    (meta / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{meta / 'tasks.json'}: {len(rows)} tasks over {sum(len(SPLIT_COMMITS[t['system']]) for t in TASKS)} repositories")


def context(task_id, binary, workspace):
    """The verbatim output of ONE trace_flow call on the task's event, from the frozen binary (isolated HOME, standalone)."""
    sys.path.insert(0, str(HERE.parents[2] / "golden"))
    import score_events as se  # noqa: E402
    truth = load_truth(task_id)
    ws = Path(workspace).resolve()
    cfg, root = ws / "meta" / f"{task_id.lower()}.toml", ws / "run" / BY_ID[task_id]["system"]
    with tempfile.TemporaryDirectory(prefix="ab-ctx-") as home:
        env = se.isolated_env(home)
        env["MESH_SOCKET_PATH"] = str(Path(home) / "m.sock")
        se.CALL_TIMEOUT_S = 600.0
        s = se.McpSession(Path(binary), cfg, root, env)
        try:
            res = s.rpc("tools/call", {"name": truth["context_tool"], "arguments": truth["context_args"]})
        finally:
            s.close()
    if res.get("isError"):
        sys.exit(f"error: {truth['context_tool']} answered isError: {res}")
    text = "".join(c.get("text", "") for c in res.get("content", []))
    CONTEXT.mkdir(exist_ok=True)
    (CONTEXT / f"{task_id}.txt").write_text(text)
    print(f"{CONTEXT / (task_id + '.txt')}: {len(text)} chars, {len(text.encode())} bytes")


# Mechanism or tool names the prompts must not contain: the prompt names the event and the change, never a tool or a consumer.
FORBIDDEN = ("mesh", "MeshMCP", "Handler", "Saga", "saga", "consumer", "subscriber", "MediatR", "Axon", "SagaEventHandler")


def selftest(workspace=None):
    assert [t["id"] for t in TASKS] == ["CH-MM", "CH-DR"]
    for t in TASKS:
        truth = load_truth(t["id"])
        assert not [w for w in FORBIDDEN if w in t["prompt"]], (t["id"], [w for w in FORBIDDEN if w in t["prompt"]])
        assert t["prompt"].endswith("still make the changes you can."), t["id"]
        repos = set(SPLIT_COMMITS[t["system"]])
        assert set(truth["repos"]) == repos, t["id"]
        assert all(s["repo"] in repos and s["must"] and s["must_not"] for s in truth["sites"]), t["id"]
        assert len({(s["repo"], s["path"]) for s in truth["sites"]}) == len(truth["sites"]), t["id"]
        assert {(r["repo"], r["path"]) for r in truth["reference"]} == {(s["repo"], s["path"]) for s in truth["sites"]}, t["id"]
        assert len({s["repo"] for s in truth["sites"]}) >= 2, t["id"]  # consumers in at least two other repositories
        re.compile(truth["decoy"])
    if workspace:
        ws = Path(workspace).resolve()
        for t in TASKS:
            truth = load_truth(t["id"])
            with tempfile.TemporaryDirectory(prefix="ab-st-") as tmp:
                copy = Path(tmp) / t["system"]
                shutil.copytree(ws / "run" / t["system"], copy, symlinks=True)
                clean = score(truth, copy)
                assert clean["recall"] == 0 and not clean["touched"] and not clean["ok"], (t["id"], clean)
                apply_reference(truth, copy)
                done = score(truth, copy)
                assert done["ok"] and done["recall"] == 1.0 and done["precision"] == 1.0 and not done["extras"], (t["id"], done)
                print(f"{t['id']}: clean recall 0, reference change recall 1.0 over {done['sites']} sites in {len({s['repo'] for s in truth['sites']})} repositories")
    print("selftest ok")


def keep_diff(task, workspace):
    """The run's diff of every child repository, kept for a manual read (run.py's next --reset-worktree erases it)."""
    out = Path.home() / "bench-change" / "results" / "diffs"
    out.mkdir(parents=True, exist_ok=True)
    ws = Path(workspace).resolve()
    text = "".join(f"### {r.name}\n{git(r, 'diff', 'HEAD')}" for r in sorted(ws.iterdir()) if (r / ".git").exists())
    (out / f"{task}-{time.strftime('%Y%m%d-%H%M%S')}.diff").write_text(text)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("workspace")
    p.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    c = sub.add_parser("check")
    c.add_argument("task", choices=list(BY_ID))
    c.add_argument("--workspace", default=".", help="the directory that holds the repositories (default: the current directory)")
    x = sub.add_parser("context")
    x.add_argument("task", choices=list(BY_ID))
    x.add_argument("--binary", required=True)
    x.add_argument("--workspace", required=True)
    s = sub.add_parser("selftest")
    s.add_argument("--workspace")
    a = ap.parse_args()
    if a.cmd == "prepare":
        return prepare(a.workspace, a.source)
    if a.cmd == "context":
        return context(a.task, a.binary, a.workspace)
    if a.cmd == "selftest":
        return selftest(a.workspace)
    truth = load_truth(a.task)
    result = score(truth, a.workspace)
    keep_diff(a.task, a.workspace)
    print(json.dumps(result))
    sys.exit(0 if result["ok"] else 1)


if __name__ == "__main__":
    main()
