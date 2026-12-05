#!/usr/bin/env python3
"""The frozen large-scale A/F/T/M task set "tasks-eda-big" (ticket 85, decisive test Amendment 2, ~/.claude/plans/v9-DECISIVE-TEST.md):
three real event-driven systems at pinned commits (saleor, novu, vendure) as one workspace, six read-only questions about how
events flow (who can trigger an event, what a function sets off, which queues and workers a request goes through, who feeds a
queue).

Truth: first pass from the sources with plain scripts and hand reading (truth/, DERIVATION.md), second pass by another agent
from the prompt text alone (second-pass-eda/prompts.json, README.md). mesh-mcp was never run or read to choose or derive
anything. `expected/<ID>.txt` is the answer set, `expected/<ID>.ignored.txt` the rows left out of the scoring in both
directions (listing one is neither rewarded nor penalised). Keep this directory outside the task workspace.

    tasks.py prepare WORKSPACE [--clones DIR]   WORKSPACE/run/eda/{saleor,novu,vendure} (the agent's cwd, alone in its parent),
                                                WORKSPACE/meta/{eda.toml,tasks.json} (not under the agent's cwd; a shell can still walk up: run.py outside_paths flags the harness file names)
    tasks.py check TASK [ANSWER_FILE]           prints the verdict (f1, precision, recall, missing, extra); exit 0 when f1 >= F1_THRESHOLD
    tasks.py loc WORKSPACE                      lines of code of the prepared workspace (scale rule: >= 1M)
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
CLONES = Path.home() / "bench-big" / "src-eda"  # <name>/ holds the commit below with every blob (not a sparse or blob:none clone)
COMMITS = {"saleor": "d2f08adcb5a3ab90d29ca2b7a4ea35bcadcc2947",
           "novu": "8f4994ac734fcb1ffa70ba7c34df8117fac1aaa4",
           "vendure": "eecc0c62a97d575d59ecce3884b4f7f350d9c90e"}
REPOS = list(COMMITS)

# The commit `prepare` must produce in each repository (fixed identity and date, upstream tree minus the agent-instruction
# files). Asserted, like tasks-k8s. Taken from a first `prepare` run and reproduced by a second, independent one.
SPLIT_COMMITS = {"saleor": "9394e2140e6b1637efd2ddbaf6769ca4f5e1d140",
                 "novu": "b2a4180a46f734a8d94455b6f7fccb13059c1f88",
                 "vendure": "7f9aa0915ca6d875165f38cf45d8e49886bc54ac"}

# Agent-instruction files are removed from the workspace copies (every arm would auto-load them, the same for all arms but not
# neutral). A path goes when its name or one of its directories is listed. `prepare` prints how many files go per repository.
AGENT_NAMES = {"agents.md", "claude.md", "gemini.md", ".cursorrules", ".windsurfrules", ".clinerules", "copilot-instructions.md"}
AGENT_DIRS = {".claude", ".cursor", ".agents", ".windsurf", ".codex", ".gemini", ".junie", ".aider"}

F1_THRESHOLD = 0.95  # `ok` (the exit status of `check`) is F1 >= this; the reported number is the F1

FINAL = "If you cannot find everything, still write your best answer."
FORMAT = ("Answer by creating a file named ANSWER.txt in the current directory (the directory that contains the repositories), "
          "one item per line, nothing else in the file (no header, no explanation, no count). Do not modify anything inside "
          "the repositories. ")
REACH = "Count what is statically reachable, any branch, any configuration"

INTRO = ("The current directory contains three separate git repositories, each the source tree of one commit of an open-source "
         "project: `saleor` (the Saleor e-commerce platform, Python and Django), `novu` (the Novu notification platform, "
         "TypeScript) and `vendure` (the Vendure e-commerce framework, TypeScript). ")

SALEOR = ("This question is about `saleor` only. Ignore every `tests` directory, every `migrations` directory and the management "
          "commands (`saleor/core/management`). " + REACH + ": a path exists when the code can follow it whatever the channel "
          "settings, feature flags, installed plugins, configured webhooks or run-time data are; a condition that never holds "
          "in practice does not remove it. A hook called on the plugin manager counts as running that hook in every plugin "
          "that defines it; a method looked up by name, a Celery task started with `.delay` or `.apply_async` and a task named "
          "by a dotted string count like direct calls; a request sent to an external app followed by the handling of that "
          "app's response counts as continuing into the code that handles the response. ")

ENTRY = ("An entry point is one of: a GraphQL mutation class of the API (write `graphql ` and the Python class name, for "
         "example `graphql ProductCreate`; queries, subscriptions and helper base classes are not entry points); a Celery task, "
         "that is a function decorated with the app's task decorator (write `task ` and its dotted import path, for example "
         "`task saleor.csv.tasks.export_products_task`); an HTTP view function routed from a `urls.py` (write `view ` and its "
         "dotted import path). ")

# why: the choice of each question and its rows are in DERIVATION.md; the sizes and hops are measured there and in README.md.
TASKS = [
    {"id": "E1", "kind": "saleor reverse: entry points that reach a method (blast radius of a deletion)",
     "prompt": INTRO + SALEOR + ENTRY + "Someone plans to delete the method `order_updated` of the class `WebhookPlugin` "
               "(`saleor/plugins/webhook/plugin.py`). List every entry point from which that method can run."},
    {"id": "E2", "kind": "saleor reverse: entry points that trigger an event",
     "prompt": INTRO + SALEOR + ENTRY + "List every entry point that can cause a webhook of the async event type "
               "`ORDER_FULLY_PAID` (the member `ORDER_FULLY_PAID` of `WebhookEventAsyncType`) to be triggered."},
    {"id": "E3", "kind": "saleor reverse: entry points that trigger an event, other mechanism",
     "prompt": INTRO + SALEOR + ENTRY + "List every entry point that can cause a webhook of the async event type "
               "`PRODUCT_VARIANT_OUT_OF_STOCK` to be triggered (that member of `WebhookEventAsyncType` only, not the members "
               "whose names merely start with it)."},
    {"id": "E4", "kind": "saleor forward: what a function sets off",
     "prompt": INTRO + SALEOR + "The function `handle_fully_paid_order` of `saleor/order/actions.py` has just run. List "
               "everything it can set off afterwards, in code reachable from it, of three kinds: an async webhook event that "
               "can be triggered (write `EVENT ` and the member name of `WebhookEventAsyncType`, for example `EVENT "
               "PRODUCT_CREATED`); a notification that can be sent through the plugin manager's `notify` (write `NOTIFY ` and "
               "the member name of `NotifyEventType`, for example `NOTIFY ACCOUNT_CONFIRMATION`); an email Celery task of the "
               "`user_email` or `admin_email` plugins that can be started (write `TASK ` and the function name, for example "
               "`TASK send_account_confirmation_email_task`). Do not list the generic delivery tasks of the webhook transport."},
    {"id": "E5", "kind": "novu forward: queues, workers and steps behind an HTTP request",
     "prompt": INTRO + "This question is about `novu` only (the `apps`, `libs` and `packages` directories; ignore tests). " + REACH +
               ": a path exists when the code can follow it whatever the configuration, feature flags or queue backend are. A "
               "client sends `POST /v1/events/trigger` (not the bulk endpoint). Follow the work through the job queues until the "
               "workflow steps run and the in-app message reaches the browser. A queue topic is a value of `JobTopicNameEnum`. "
               "List: `queue <topic>` for each queue topic that this request can put jobs on; `worker <ClassName>` for the "
               "concrete worker class that consumes each of those topics (the class that extends a `*WorkerService` base class); "
               "`producer <ClassName> <topic>` for each class whose own source file contains the call that adds jobs to one of "
               "those queues (write the class that contains the `add` or `addBulk` call itself, not a subclass or caller); "
               "`step <ClassName>` for the class (use case) that executes each type of workflow step the system can run."},
    {"id": "E6", "kind": "vendure reverse: everything that feeds a queue",
     "prompt": INTRO + "This question is about `vendure` only (the `packages` directory; ignore tests, e2e, dev-server, the "
               "dashboard, the admin UI, the CLI and the `create` package). " + REACH + ": every event publication counts, "
               "whatever the value of the event's type field. The default search plugin keeps its data up to date through a job "
               "queue named `update-search-index`. List every place that publishes an event that can lead, directly or through "
               "other events and other job queues, to a job being added to that queue. Write `<ClassName>.<methodName> "
               "<EventClassName>`: the method in whose body the `publish` call appears (a function defined inside a method "
               "counts as that method) and the class of the published event. Do not list the places that add jobs to the "
               "queue or call the services that publish."},
]


def full_prompt(t):
    return t["prompt"] + " " + FORMAT + FINAL


def _read(path):
    return [l for l in path.read_text().splitlines() if l.strip() and not l.startswith("#")] if path.is_file() else []


def expected(task_id):
    return _read(HERE / "expected" / f"{task_id}.txt")


def ignored(task_id):
    return _read(HERE / "expected" / f"{task_id}.ignored.txt")


def normalise(lines):
    """Case, backticks, bullets, a leading `./`, a trailing `/` and runs of blanks are ignored."""
    out = set()
    for line in lines:
        w = " ".join(line.strip().lstrip("-*").replace("`", "").split()).rstrip("/").lower()
        w = w[2:] if w.startswith("./") else w
        if w:
            out.add(w)
    return out


def verdict(task_id, text):
    """(ok, detail): detail has missing, extra, precision, recall, f1. Ignored rows are dropped from the answer before scoring."""
    want = normalise(expected(task_id))
    got = normalise(text.splitlines()) - normalise(ignored(task_id))
    hit = len(want & got)
    p, r = (hit / len(got) if got else 0.0), hit / len(want)
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return f1 >= F1_THRESHOLD, {"missing": sorted(want - got)[:50], "extra": sorted(got - want)[:50], "n_expected": len(want),
                                "n_answer": len(got), "precision": round(p, 3), "recall": round(r, 3), "f1": round(f1, 3)}


def git(repo, *args, env=None, raw=False):
    out = subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, env=env).stdout
    return out if raw else out.decode().strip()


def is_agent_file(path):
    parts = path.split("/")
    return parts[-1].lower() in AGENT_NAMES or any(p in AGENT_DIRS for p in parts[:-1]) or parts[0] in AGENT_DIRS


def upstream_files(clone, commit):
    """{path: (mode, blob)} of the pinned commit, and the paths left out (agent-instruction files, submodule links)."""
    kept, dropped = {}, []
    for row in git(clone, "ls-tree", "-r", "-z", commit).split("\0"):
        if row:
            meta, path = row.split("\t", 1)
            mode, _, blob = meta.split()
            if mode == "160000":  # a submodule (novu `.source`): the commit's objects are not in the clone, nothing to write
                dropped.append(path)
            elif is_agent_file(path):
                dropped.append(path)
            else:
                kept[path] = (mode, blob)
    return kept, dropped


def materialize(clone, dest, files):
    """Write {path: (mode, blob)} under dest straight from the blobs (no `git archive`: export-subst would rewrite files)."""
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
    proc.stdout.close()
    proc.wait()


def build(clone, dest, name):
    """One repository: the pinned tree minus agent-instruction files, one commit with a fixed identity and date. Returns
    (commit, number of agent files left out)."""
    commit = COMMITS[name]
    if git(clone, "rev-parse", commit + "^{commit}") != commit:
        sys.exit(f"error: {clone} has no commit {commit}")
    want, dropped = upstream_files(clone, commit)
    dest.mkdir(parents=True)
    materialize(clone, dest, want)
    ident = {"GIT_AUTHOR_NAME": "ab-eda", "GIT_AUTHOR_EMAIL": "ab-eda@invalid", "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
             "GIT_COMMITTER_NAME": "ab-eda", "GIT_COMMITTER_EMAIL": "ab-eda@invalid", "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z"}
    env = {**os.environ, **ident, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    git(dest, "init", "-q", "-b", "main", env=env)
    (dest / ".git" / "info" / "attributes").write_text("* -text -eol -filter -ident\n")
    git(dest, "add", "-A", "-f", env=env)  # -f: the upstream .gitignore files must not drop tracked files
    git(dest, "commit", "-q", "-m", f"{name} at {commit} without agent-instruction files", env=env)
    got = {}
    for row in git(dest, "ls-files", "-s", "-z").split("\0"):
        if row:
            meta, p = row.split("\t", 1)
            got[p] = (meta.split()[0], meta.split()[1])
    if got != want:
        sys.exit(f"error: {name}: tree differs from upstream minus agent files ({len(got)} vs {len(want)} files)")
    return git(dest, "rev-parse", "HEAD"), len(dropped)


def prepare(workspace, clones):
    ws = Path(workspace).resolve()
    repos_dir, meta = ws / "run" / "eda", ws / "meta"
    for d in (repos_dir, meta):
        if d.exists():
            sys.exit(f"error: {d} exists (remove it: the workspace is rebuilt from scratch)")
    built = {n: build(Path(clones) / n, repos_dir / n, n) for n in REPOS}
    commits = {n: c for n, (c, _) in built.items()}
    print("paths left out (agent-instruction files and submodule links): " + json.dumps({n: k for n, (_, k) in built.items()}))
    if commits != SPLIT_COMMITS:
        sys.exit("error: the commits differ from SPLIT_COMMITS:\n" + json.dumps(commits, indent=4))
    meta.mkdir()
    cfg = meta / "eda.toml"  # one config for every task and arm: the three repositories are the roots
    roots = ", ".join(json.dumps(str(repos_dir / n)) for n in REPOS)
    cfg.write_text(f'[workspace]\nname = "eda"\nversion = "1.0.0"\nroots = [{roots}]\n\n[engines.contracts]\nenabled = true\n')
    rows = [{"id": t["id"], "prompt": full_prompt(t), "repo": str(repos_dir), "repos": commits, "mesh_config": str(cfg),
             "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()), "check", t["id"]]))}
            for t in TASKS]
    (meta / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{meta / 'tasks.json'}: {len(rows)} tasks over {len(commits)} repositories")


CODE_EXT = {".py", ".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs", ".graphql", ".sql", ".sh", ".html", ".css", ".scss"}
TEST_PART = re.compile(r"(^|/)(tests?|__tests__|e2e|spec|specs|fixtures|migrations)(/|$)|\.(spec|test|e2e-spec)\.[jt]sx?$|(^|/)test_[^/]*\.py$")
GENERATED_PART = re.compile(r"(^|/)(internal-sdk|generated|graphql/schema\.graphql)(/|$)|\.d\.ts$|\.generated\.")


def loc(workspace):
    """Lines (wc -l semantics) of tracked source files, per repository, in three cuts: all code files, without tests and
    migrations, and also without generated code (the novu SDK, `.d.ts`)."""
    ws = Path(workspace).resolve() / "run" / "eda"
    out = {}
    for n in REPOS:
        a = b = c = 0
        for f in git(ws / n, "ls-files", "-z").split("\0"):
            p = ws / n / f
            if f and p.suffix in CODE_EXT and p.is_file() and not p.is_symlink():
                k = p.read_bytes().count(b"\n")
                a += k
                if not TEST_PART.search(f):
                    b += k
                    if not GENERATED_PART.search(f):
                        c += k
        out[n] = {"code_files": a, "without_tests_migrations": b, "without_generated_too": c}
    out["total"] = {k: sum(out[n][k] for n in REPOS) for k in out["saleor"]}
    print(json.dumps(out, indent=1))


# Words a prompt must not contain (case-insensitive): the product's vocabulary and the names of tools. (`index` is not banned
# here, unlike tasks-k8s: the vendure queue is named `update-search-index`.)
BANNED_WORDS = ("mesh", "mcp", "find_dependents", "analyze_impact", "smart_search", "diff_mesh", "tree-sitter", "grep", "ripgrep")
# What a row looks like, per task: a closed vocabulary keeps the F1 fair.
ROW = {"E1": r"(graphql [A-Z]\w+|task saleor(\.\w+)+|view saleor(\.\w+)+)",
       "E2": r"(graphql [A-Z]\w+|task saleor(\.\w+)+|view saleor(\.\w+)+)",
       "E3": r"(graphql [A-Z]\w+|task saleor(\.\w+)+|view saleor(\.\w+)+)",
       "E4": r"(EVENT [A-Z_]+|NOTIFY [A-Z_]+|TASK [a-z_]+)",
       "E5": r"(queue [\w\-]+|worker [A-Z]\w+|producer [A-Z]\w+ [\w\-]+|step [A-Z]\w+)",
       "E6": r"[A-Z]\w+\.\w+ [A-Z]\w+Event"}
# Scale rule (Amendment 1.1): >= 200 items OR a chain of >= 3 hops from the prompt's starting point. None of the six reaches 200
# items; each is kept for its chain, measured in DERIVATION.md (the shortest chain to the farthest scored row, in hops).
HOPS = {"E1": 8, "E2": 10, "E3": 15, "E4": 9, "E5": 20, "E6": 8}


def selftest():
    assert [t["id"] for t in TASKS] == ["E1", "E2", "E3", "E4", "E5", "E6"]
    assert set(COMMITS) == set(REPOS) and all(len(c) == 40 for c in COMMITS.values())
    assert is_agent_file("AGENTS.md") and is_agent_file("saleor/graphql/CLAUDE.md") and is_agent_file(".cursor/rules/a.mdc")
    assert is_agent_file("docs/AGENTS.md") and is_agent_file(".claude/skills/x/SKILL.md") and not is_agent_file("saleor/agents/a.py")
    assert not is_agent_file("README.md") and not is_agent_file("apps/api/src/app/agents/agents.module.ts")
    for t in TASKS:
        tid, exp, ign = t["id"], expected(t["id"]), ignored(t["id"])
        assert exp and len(set(exp)) == len(exp), tid
        assert not set(exp) & set(ign), tid
        assert all(re.fullmatch(ROW[tid], x) for x in exp + ign), (tid, [x for x in exp + ign if not re.fullmatch(ROW[tid], x)])
        good = "\n".join(f"- `{x}`" for x in reversed(exp)) + "\n\n"
        ok, d = verdict(tid, good)
        assert ok and d["f1"] == 1.0, tid
        assert verdict(tid, good + "\n".join(ign))[1]["f1"] == 1.0, tid  # an ignored row is neither rewarded nor penalised
        assert verdict(tid, "\n".join(ign) or "nothing")[1]["f1"] == 0.0, tid
        assert not verdict(tid, "")[0], tid
        assert verdict(tid, "\n".join(exp) + "\nnot a row")[1]["precision"] < 1, tid
        assert verdict(tid, "\n".join(exp[1:]))[1]["recall"] < 1, tid
        p = full_prompt(t)
        assert not [w for w in BANNED_WORDS if w in p.lower()], (tid, p)
        assert p.endswith(FINAL) and "statically reachable, any branch, any configuration" in p, tid
        assert "in which order" not in p.lower() and "ANSWER.txt" not in t["prompt"], tid
        assert HOPS[tid] >= 3, tid
    print("selftest ok")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("workspace")
    p.add_argument("--clones", type=Path, default=CLONES)
    c = sub.add_parser("check")
    c.add_argument("task")
    c.add_argument("answer", nargs="?", default="ANSWER.txt")
    sub.add_parser("loc").add_argument("workspace")
    sub.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd == "prepare":
        return prepare(a.workspace, a.clones)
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
