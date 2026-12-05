#!/usr/bin/env python3
"""The frozen multi-repository A/B task set: prompts, pinned commits and expected answers.

One workspace (a directory whose children are separate git repositories), two questions whose answer needs several
of those repositories. The truth was established by reading and grepping the sources at the pinned commit, never by
asking mesh-mcp (evidence per item: README.md).

    tasks.py prepare WORKSPACE [--clones DIR ...] [--tasks ID ...]   split repositories, mesh config and tasks.json
    tasks.py check TASK [ANSWER_FILE]               exit 0 when ANSWER.txt is exactly the expected set
    tasks.py selftest

Keep this file outside the task repositories: it holds the answers.
"""
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

HOME = Path.home()
CLONES = [HOME / "bench-repos-eda", HOME / "bench-repos-micro"]

# dotnet/eShop is one repository; each directory under src/ becomes one git repository of the workspace.
SOURCE = {"repo": "eShop", "commit": "3c6e531a6063676ece317644f72172fb42a935b3", "subdir": "src", "workspace": "eshop"}

# The commit `prepare` must produce in each split repository (fixed author, committer and date, so it is
# deterministic). Its tree is asserted equal to the upstream tree `<commit>:src/<name>`.
SPLIT_COMMITS = {
    "Basket.API": "c8d71eacfa86f79c2bf165a174e3868e8b3798b9",
    "Catalog.API": "f688c19d23d773614354eddbab62d0c3945b27f2",
    "ClientApp": "d0397352432ba7343aa074da0e0d1599959196d9",
    "EventBus": "2983add2a929cbad7c1d69f8c40a1a3bc38e8f50",
    "EventBusRabbitMQ": "9b97131313a87183ff3bd89c6508464f204c5892",
    "HybridApp": "5a17efe0e7e995fb85b71927c83a92bda079f7ae",
    "Identity.API": "c90f1e83a05115da7436a3c8c8baf01347e620b2",
    "IntegrationEventLogEF": "e273ebaa7eae1750ae32bb2473db01ee626d0678",
    "OrderProcessor": "ff627d9a0427d6d0e0d9345f78b1c49ed8801c32",
    "Ordering.API": "fbd06056daf02ba5ed7e1a651b2785a73faf7f97",
    "Ordering.Domain": "86c9fdc1997329cbe805eee3aafc39851ddad92c",
    "Ordering.Infrastructure": "c7c5fbd4774e478ded957ed020f6e8f3e301fe4d",
    "PaymentProcessor": "0217087780cecf06c069df81601201de50eba8ed",
    "Shared": "4bf27afcf3e0cd672dfa4e3e55d12c9371552edf",
    "WebApp": "a9529eef4ca406fc64c42d4a00a673e8642a32db",
    "WebAppComponents": "6e60fddf255c514d5d7c8dc78ed640c75f477860",
    "WebhookClient": "29eeaae655c1651e60c5dcd6f14a3e8ffaf2d191",
    "Webhooks.API": "ae18c7f92449cf8712d915e1fad8e55f59b05cea",
    "eShop.AppHost": "9b5b265dc1e3f2ac2da803a9030d1beb115f1675",
    "eShop.ServiceDefaults": "a8d8d56f477d12f12cada0e0f836f5b0cc99e8a7",
}

# Appended to every prompt: the same words in both arms, naming no tool.
FORMAT = (" Answer by creating a file named ANSWER.txt in the current directory (the directory that contains the "
          "repositories), one item per line, nothing else in the file (no header, no explanation). Do not modify "
          "anything inside the repositories.")

INTRO = ("The current directory contains the separate git repositories of one shop application: each directory is "
         "one repository (a service or a library). The services exchange integration events through a message bus. ")

# Both tasks are the level 2 pilot set (docs/dev/vision.md): exactly 2 tasks, so `--arms C --reps 3` is 6 runs.
TASKS = [
    {"id": "M1", "family": "multi-repo",
     "mesh": "typed in-house event bus: documented as not read (docs/eda-known-limits.md L07), the question it may lose",
     "prompt": INTRO + "The order grace-period timer has just published a GracePeriodConfirmedIntegrationEvent for an "
               "order that is in status Submitted. Assume every item of the order has stock, the payment succeeds and "
               "nothing else is triggered from outside. List every integration event that gets published afterwards, "
               "directly or through later events, until nothing more is published, with the repository whose code "
               "publishes it: the service whose own application code decides to publish that event, not the shared "
               "event-bus library (EventBusRabbitMQ) that carries it and not the domain-model repository "
               "(Ordering.Domain) where domain events are raised. Do not list the starting event. Write one line per event, as "
               "`RepositoryDirectory EventClassName`.",
     "expected": ["Ordering.API OrderStatusChangedToAwaitingValidationIntegrationEvent",
                  "Catalog.API OrderStockConfirmedIntegrationEvent",
                  "Ordering.API OrderStatusChangedToStockConfirmedIntegrationEvent",
                  "PaymentProcessor OrderPaymentSucceededIntegrationEvent",
                  "Ordering.API OrderStatusChangedToPaidIntegrationEvent"]},
    {"id": "M2", "family": "multi-repo",
     "mesh": "same bus; the class declarations are plain symbols, the publish and subscribe sites may be missed",
     "prompt": INTRO + "A message is routed by the name of its event class. The event class "
               "OrderStatusChangedToPaidIntegrationEvent is going to be renamed. List the repositories whose code "
               "must change for that message to keep flowing between services: write `publish RepositoryDirectory` "
               "for each repository that publishes this event and `subscribe RepositoryDirectory` for each "
               "repository that subscribes to it. Other classes whose names merely contain this name do not count.",
     "expected": ["publish Ordering.API", "subscribe Catalog.API", "subscribe WebApp", "subscribe Webhooks.API"]},
    # Backlog 14 (user decision 2026-12-02): M1 and M2 asked by behaviour, naming no event class, same expected answers.
    {"id": "M3", "family": "multi-repo", "same_as": "M1",
     "mesh": "M1 without the starting class name: the agent must first find which event ends the grace period",
     "prompt": INTRO + "The background order processor has just decided that the grace period of an order is over, and "
               "the order is in status Submitted. Assume every item of the order has stock, the payment succeeds and "
               "nothing else is triggered from outside. List every integration event that gets published afterwards, "
               "directly or through later events, until nothing more is published, with the repository whose code "
               "publishes it: the service whose own application code decides to publish that event, not the shared "
               "event-bus library that carries it and not the domain-model repository where domain events are raised. "
               "Do not list the event that announces the end of the grace period itself. Write one line per event, as "
               "`RepositoryDirectory EventClassName`.",
     "expected": ["Ordering.API OrderStatusChangedToAwaitingValidationIntegrationEvent",
                  "Catalog.API OrderStockConfirmedIntegrationEvent",
                  "Ordering.API OrderStatusChangedToStockConfirmedIntegrationEvent",
                  "PaymentProcessor OrderPaymentSucceededIntegrationEvent",
                  "Ordering.API OrderStatusChangedToPaidIntegrationEvent"]},
    {"id": "M4", "family": "multi-repo", "same_as": "M2",
     "mesh": "M2 without the class name: the agent must first find which event the ordering service publishes once an order is paid",
     "prompt": INTRO + "A message is routed by the name of its event class. The integration event that the ordering "
               "service publishes once it has recorded an order as paid (after the payment succeeded) is going to be "
               "renamed. List the repositories whose code must change for that message to keep flowing between "
               "services: write `publish RepositoryDirectory` for each repository that publishes this event and "
               "`subscribe RepositoryDirectory` for each repository that subscribes to it. Domain events do not count.",
     "expected": ["publish Ordering.API", "subscribe Catalog.API", "subscribe WebApp", "subscribe Webhooks.API"]},
]
PILOT = {"level 2": ["M1", "M2"], "backlog 14": ["M3", "M4"]}


def normalise(lines):
    out = set()
    for line in lines:
        item = " ".join(line.strip().lstrip("-*").replace("`", "").split()).rstrip("/").lower()
        if item:
            out.add(item[2:] if item.startswith("./") else item)
    return out


def verdict(task, text):
    want, got = normalise(task["expected"]), normalise(text.splitlines())
    return want == got, sorted(want - got), sorted(got - want)


def git(repo, *args, env=None):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
                          env=env).stdout.strip()


def split(source, dest, name):
    """One upstream directory as a one-commit repository whose tree is the upstream tree."""
    dest.mkdir(parents=True)
    archive = subprocess.Popen(["git", "-C", str(source), "archive", f"{SOURCE['commit']}:{SOURCE['subdir']}/{name}"],
                               stdout=subprocess.PIPE)
    subprocess.run(["tar", "-x", "-C", str(dest)], stdin=archive.stdout, check=True)
    if archive.wait():
        sys.exit(f"error: git archive failed for {name}")
    ident = {"GIT_AUTHOR_NAME": "ab-split", "GIT_AUTHOR_EMAIL": "ab-split@invalid", "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
             "GIT_COMMITTER_NAME": "ab-split", "GIT_COMMITTER_EMAIL": "ab-split@invalid",
             "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z"}
    env = {**os.environ, **ident, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    git(dest, "init", "-q", "-b", "main", env=env)
    git(dest, "add", "-A", "-f", env=env)  # -f: the upstream .gitignore files must not drop tracked files
    git(dest, "commit", "-q", "-m", f"split of {SOURCE['repo']} {SOURCE['subdir']}/{name} at {SOURCE['commit']}", env=env)
    upstream = git(source, "rev-parse", f"{SOURCE['commit']}:{SOURCE['subdir']}/{name}")
    if git(dest, "rev-parse", "HEAD^{tree}") != upstream:
        sys.exit(f"error: {name}: tree {git(dest, 'rev-parse', 'HEAD^{tree}')} differs from upstream {upstream}")
    return git(dest, "rev-parse", "HEAD")


def prepare(workspace, clones, ids):
    ws = Path(workspace).resolve()
    source = next((d / SOURCE["repo"] for d in clones if (d / SOURCE["repo"] / ".git").is_dir()), None)
    if source is None:
        sys.exit(f"error: no clone of {SOURCE['repo']} in {', '.join(map(str, clones))}")
    repos_dir = ws / SOURCE["workspace"]
    if repos_dir.exists():
        sys.exit(f"error: {repos_dir} exists (remove it: the workspace is rebuilt from scratch)")
    names = git(source, "ls-tree", "--name-only", SOURCE["commit"], SOURCE["subdir"] + "/").splitlines()
    commits = {n.split("/", 1)[1]: split(source, repos_dir / n.split("/", 1)[1], n.split("/", 1)[1]) for n in names}
    if commits != SPLIT_COMMITS:
        sys.exit("error: the split differs from SPLIT_COMMITS:\n" + json.dumps(commits, indent=4))
    (ws / "cfg").mkdir(exist_ok=True)
    cfg = ws / "cfg" / f"{SOURCE['workspace']}.toml"
    roots = ", ".join(json.dumps(str(repos_dir / n)) for n in sorted(commits))
    cfg.write_text(f'[workspace]\nname = "{SOURCE["workspace"]}"\nversion = "1.0.0"\nroots = [{roots}]\n\n'
                   "[engines.contracts]\nenabled = true\n")
    rows = [{"id": t["id"], "prompt": t["prompt"] + FORMAT, "repo": str(repos_dir), "repos": commits,
             "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()), "check", t["id"]])),
             "mesh_config": str(cfg)} for t in TASKS if t["id"] in ids]
    (ws / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{ws / 'tasks.json'}: {len(rows)} tasks over {len(commits)} repositories")


def named_classes(task):
    """CamelCase identifiers of three or more words the prompt spells out (an event class or its stem), except the
    answer-format placeholders."""
    return sorted(set(re.findall(r"\b(?:[A-Z][a-z0-9]+){3,}\b", task["prompt"])) - {"RepositoryDirectory", "EventClassName"})


def selftest():
    for t in TASKS:
        good = "\n".join(f"- `{x}`" for x in reversed(t["expected"])) + "\n\n"
        assert verdict(t, good)[0], t["id"]
        assert not verdict(t, "\n".join(t["expected"][1:]))[0], t["id"]
        assert not verdict(t, good + "publish Extra\n")[0], t["id"]
        assert not verdict(t, "")[0], t["id"]
        assert len(normalise(t["expected"])) == len(t["expected"]), t["id"]
        assert "mesh" not in t["prompt"].lower(), t["id"]
    assert [t["id"] for t in TASKS] == ["M1", "M2", "M3", "M4"]
    by_id = {t["id"]: t for t in TASKS}
    for t in TASKS:
        if "same_as" in t:
            assert t["expected"] == by_id[t["same_as"]]["expected"], t["id"]
            assert not named_classes(t), (t["id"], named_classes(t))  # backlog 14: no event class in the prompt
    assert named_classes(by_id["M1"]) and named_classes(by_id["M2"])  # the check sees a named class
    assert all(len(ids) == 2 and set(ids) <= set(by_id) for ids in PILOT.values())  # a pilot set: 2 tasks, 6 runs
    dirs = set(SPLIT_COMMITS)
    for item in [x for t in TASKS for x in t["expected"]]:
        assert item.split()[0] in dirs or item.split()[1] in dirs, item
    assert all(len(c) == 40 for c in SPLIT_COMMITS.values())
    print("selftest ok")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("workspace")
    p.add_argument("--clones", nargs="+", type=Path, default=CLONES)
    p.add_argument("--tasks", nargs="+", choices=[t["id"] for t in TASKS], default=PILOT["level 2"],
                   help="tasks written to tasks.json (default: the level 2 pilot set M1 M2; backlog 14: M3 M4)")
    c = sub.add_parser("check")
    c.add_argument("task")
    c.add_argument("answer", nargs="?", default="ANSWER.txt")
    sub.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd == "prepare":
        return prepare(a.workspace, a.clones, a.tasks)
    if a.cmd == "selftest":
        return selftest()
    task = next((t for t in TASKS if t["id"] == a.task), None)
    if task is None:
        sys.exit(f"unknown task {a.task}")
    path = Path(a.answer)
    ok, missing, extra = verdict(task, path.read_text(errors="replace") if path.is_file() else "")
    print(json.dumps({"ok": ok, "missing": missing, "extra": extra}))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
