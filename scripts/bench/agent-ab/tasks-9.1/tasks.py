#!/usr/bin/env python3
"""The frozen gate-3 task set for the `ask_mesh` prototype: prompts, pinned commits, expected answers.

The truth was established by reading and grepping the sources at the pinned commits, never by asking mesh-mcp.

    tasks.py prepare WORKSPACE [--clones DIR ...]   throwaway repo copies, mesh configs and tasks.json
    tasks.py check TASK [ANSWER_FILE]               exit 0 when ANSWER.txt is exactly the expected set
    tasks.py selftest

Keep this file outside the task repositories: it holds the answers.
"""
import argparse
import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

HOME = Path.home()
CLONES = [HOME / "bench-repos-eda"]

# Appended to every prompt: the same words in every arm, naming no tool.
FORMAT = (" Answer by creating a file named ANSWER.txt at the root of the repository, one item per line, "
          "nothing else in the file (no header, no explanation). Do not modify any other file.")

# `roots`: the mesh workspace roots, relative to the repository (default: the repository itself).
TASKS = [
    {"id": "E1", "family": "chain", "repo": "eShop", "commit": "3c6e531a6063676ece317644f72172fb42a935b3",
     "note": "chain crossing services; the Ordering service moves through MediatR commands and domain events, "
             "a link no static event graph is expected to follow; a stock rejection publishes nothing",
     "prompt": "In this repository (an e-commerce application of several services under src/), the Ordering service "
               "publishes the integration event OrderStatusChangedToAwaitingValidationIntegrationEvent. Following "
               "only the application code under src/ (not tests), list every integration event class that is "
               "published as a direct or indirect consequence, until nothing more is published without a new "
               "external action. A command or domain event that leads to a publish is a link of the chain. Do not "
               "list the starting event. Write one class name per line.",
     "expected": ["OrderStockConfirmedIntegrationEvent", "OrderStockRejectedIntegrationEvent",
                  "OrderStatusChangedToStockConfirmedIntegrationEvent", "OrderPaymentSucceededIntegrationEvent",
                  "OrderPaymentFailedIntegrationEvent", "OrderStatusChangedToPaidIntegrationEvent",
                  "OrderStatusChangedToCancelledIntegrationEvent"]},
    {"id": "K1", "family": "map", "repo": "sample-spring-kafka-microservices",
     "commit": "ca888d18cfb14a2792e829023fa466a2e027fda1",
     "roots": ["order-service", "payment-service", "stock-service"],
     "note": "three services as three workspace roots; one of them reads and writes topics through Kafka Streams",
     "prompt": "This repository has three Spring Boot services in the directories order-service/, payment-service/ "
               "and stock-service/. For each service, which Kafka topics does it publish messages to (producing "
               "records, a Kafka Streams output included) and which does it read from (a listener or a Kafka "
               "Streams input)? Creating a topic is neither. Write one line per link, as `publish service topic` or "
               "`consume service topic`, service being the directory name.",
     "expected": ["publish order-service orders", "consume order-service payment-orders",
                  "consume order-service stock-orders", "consume order-service orders",
                  "consume payment-service orders", "publish payment-service payment-orders",
                  "consume stock-service orders", "publish stock-service stock-orders"]},
    {"id": "G1", "family": "wildcard", "repo": "nats.go", "commit": "88c40743b3f3ad66d2dc67a3acd018519a55d2a9",
     "note": "subject wildcards: text search on the subject name misses the wildcard subscribers",
     "prompt": "In examples/docs/, which example programs (directory names) contain a core NATS subscription "
               "(Subscribe or QueueSubscribe on a connection, not a JetStream consumer) that would receive a message "
               "published to the subject `orders.new`? NATS wildcards apply: `*` replaces exactly one token, `>` "
               "replaces one or more trailing tokens. Write one directory name per line.",
     "expected": ["queue-groups-mixed-subscribers", "queue-groups-basic",
                  "learn-core-nats-subjects-and-wildcards-wildcard-multi", "subjects-monitoring"]},
    {"id": "C1", "family": "chain", "repo": "nest-cqrs-example", "commit": "5e920b89fceb39f91c2c533e99a6cc27b6681ad4",
     "note": "a 31-file repository: small enough for text search, a control where the tool may only cost",
     "prompt": "The command KillDragonCommand is executed and succeeds. Following only the code under src/, list "
               "everything that then happens automatically: every event a model applies and every command a saga "
               "sends, until nothing more happens without a new command from outside. Do not list the starting "
               "command. Write one class name per line.",
     "expected": ["HeroKilledDragonEvent", "DropAncientItemCommand", "HeroFoundItemEvent"]},
]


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


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


def prepare(workspace, clones):
    ws = Path(workspace).resolve()
    for sub in ("repos", "cfg"):
        (ws / sub).mkdir(parents=True, exist_ok=True)
    rows = []
    for t in TASKS:
        source = next((d / t["repo"] for d in clones if (d / t["repo"] / ".git").is_dir()), None)
        if source is None:
            sys.exit(f"error: no clone of {t['repo']} in {', '.join(map(str, clones))}")
        dest = ws / "repos" / t["repo"]
        if not dest.exists():
            shutil.copytree(source, dest, symlinks=True)
        # The copy is throwaway: bring it to the pinned commit with no local files.
        git(dest, "reset", "-q", "--hard", t["commit"])
        git(dest, "clean", "-qfdx")
        roots = [str(dest / r) for r in t.get("roots", ["."])]
        cfg = ws / "cfg" / f"{t['repo']}.toml"
        cfg.write_text(f'[workspace]\nname = "{t["repo"]}"\nversion = "1.0.0"\nroots = {json.dumps(roots)}\n\n'
                       "[engines.contracts]\nenabled = true\n")
        rows.append({"id": t["id"], "prompt": t["prompt"] + FORMAT, "repo": str(dest), "commit": t["commit"],
                     "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()),
                                                                "check", t["id"]])),
                     "mesh_config": str(cfg)})
    here = Path(__file__).resolve().parent
    for f in ("suffix-D.txt", "suffix-E.txt", "routing-askmesh.md"):
        shutil.copy(here / f, ws / f)
    (ws / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{ws / 'tasks.json'}: {len(rows)} tasks")


def selftest():
    for t in TASKS:
        good = "\n".join(f"- `{x}`" for x in reversed(t["expected"])) + "\n\n"
        assert verdict(t, good)[0], t["id"]
        assert not verdict(t, "\n".join(t["expected"][1:]))[0], t["id"]
        assert not verdict(t, good + "Extra\n")[0], t["id"]
        assert not verdict(t, "")[0], t["id"]
        assert len(normalise(t["expected"])) == len(t["expected"]), t["id"]
    assert len({t["id"] for t in TASKS}) == len(TASKS) == 4
    print("selftest ok")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("workspace")
    p.add_argument("--clones", nargs="+", type=Path, default=CLONES)
    c = sub.add_parser("check")
    c.add_argument("task")
    c.add_argument("answer", nargs="?", default="ANSWER.txt")
    sub.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd == "prepare":
        return prepare(a.workspace, a.clones)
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
