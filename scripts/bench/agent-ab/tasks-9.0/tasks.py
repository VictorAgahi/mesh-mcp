#!/usr/bin/env python3
"""The frozen 9.0 A/B task set: prompts, pinned commits and expected answers.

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
CLONES = [HOME / "bench-repos-eda", HOME / "bench-repos-micro"]

# Appended to every prompt: the same words in both arms, naming no tool.
FORMAT = (" Answer by creating a file named ANSWER.txt at the root of the repository, one item per line, "
          "nothing else in the file (no header, no explanation). Do not modify any other file.")

ORDER_PREPARED = [
    "drestaurant-libs/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt",
    "drestaurant-libs/drestaurant-order/src/main/kotlin/com/drestaurant/order/domain/Order.kt",
] + [f"drestaurant-apps/{p}" for p in (
    "drestaurant-microservices-websockets/drestaurant-microservices-websockets-query/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt",
    "drestaurant-microservices/drestaurant-microservices-query/src/main/kotlin/com/drestaurant/query/handler/OrderEventHandler.kt",
    "drestaurant-microservices-rest-2/drestaurant-microservices-rest-2-query/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt",
    "drestaurant-monolith-websockets/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt",
    "drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt",
    "drestaurant-monolith/src/main/kotlin/com/drestaurant/query/handler/OrderEventHandler.kt",
    "drestaurant-monolith-rest/src/main/kotlin/com/drestaurant/query/handler/OrderHandler.kt",
)]

# `mesh` is the coverage of the repository measured before choosing the tasks, `family` the group its results are
# reported in (see README).
TASKS = [
    {"id": "T3", "family": "known-name", "repo": "online-boutique", "commit": "38e7348eb289eb5b87c0c6e8cb19ced0449dc389",
     "mesh": "not in the event benchmark",
     "prompt": "In this repository, which services (directory names directly under src/) call the gRPC method "
               "CurrencyService.Convert as part of the application? Do not count a service's own test client, "
               "generated code or the server implementation. Write one directory name per line.",
     "expected": ["checkoutservice", "frontend"]},
    {"id": "T4", "family": "known-name", "repo": "go-coffeeshop", "commit": "22d33190a0cf81630878e47bafae2de7c0abb783",
     "mesh": "0/12 sites",
     "prompt": "In this repository, which services (directory names under cmd/) publish messages to the RabbitMQ "
               "exchange `counter-order-exchange`, and which consume from the queue `counter-order-queue`? Write one "
               "line per service, as `producer name` or `consumer name`.",
     "expected": ["producer barista", "producer kitchen", "consumer counter"]},
    {"id": "T5", "family": "known-name", "repo": "digital-restaurant", "commit": "920248e62c5b7d9b8d3c365b2f911355aa19c7db",
     "mesh": "241/241 sites",
     "prompt": "In this repository, which source files declare a handler that receives the event OrderPreparedEvent "
               "(exactly that class, any kind of event handler, including event-sourcing and saga handlers)? Ignore "
               "tests. Write one repository-relative file path per line.",
     "expected": ORDER_PREPARED},

    {"id": "N1", "family": "multi-step", "repo": "modular-monolith-with-ddd",
     "commit": "91c8ef24b4cb6ef558c95d8267fa07d68c7059f8", "mesh": "88/102 sites",
     "prompt": "The modules under src/Modules/ talk to each other through integration events on an events bus. Check "
               "that wiring and report two kinds of defect. (1) An integration event that some module subscribes to "
               "but that no code ever publishes: write `never-published EventClassName`. (2) A module that subscribes "
               "to an integration event but has no class of its own that handles that specific event type: write "
               "`unhandled ModuleDirectory EventClassName`. The generic forwarder every module uses to store incoming "
               "events does not count as handling one. Commented-out code does not count. Ignore tests.",
     "expected": ["never-published MemberCreatedIntegrationEvent",
                  "unhandled UserAccess MemberCreatedIntegrationEvent",
                  "unhandled Payments MeetingGroupProposalAcceptedIntegrationEvent"]},
    {"id": "N2", "family": "multi-step", "repo": "digital-restaurant",
     "commit": "920248e62c5b7d9b8d3c365b2f911355aa19c7db", "mesh": "241/241 sites",
     "prompt": "A restaurant sends the command MarkRestaurantOrderAsPreparedCommand and it succeeds. Following only "
               "the domain code under drestaurant-libs/, list everything that then happens automatically: every event "
               "an aggregate applies and every command a saga sends, until nothing more happens without a new command "
               "from outside. Do not list the starting command. Write one class name per line.",
     "expected": ["RestaurantOrderPreparedEvent", "MarkOrderAsPreparedInternalCommand", "OrderPreparedEvent",
                  "CreateCourierOrderCommand", "CourierOrderCreatedEvent",
                  "MarkOrderAsReadyForDeliveryInternalCommand", "OrderReadyForDeliveryEvent"]},
    {"id": "N3", "family": "multi-step", "repo": "python-kafka-microservices",
     "commit": "506301a8437d1a5df7e1e1346bfdde7a9d59d144", "mesh": "0/9 sites",
     "prompt": "Map the Kafka wiring of the Python programs directly under app/ (the web app and the msvc_* services): "
               "for each one, which topics it publishes to and which it subscribes to. Give the real topic names, not "
               "the configuration keys or Python variable names. Ignore anything outside those Python programs (SQL, "
               "Terraform). Write one line per link, as `publish program topic` or `consume program topic`, where "
               "program is the file name without .py.",
     "expected": ["publish webapp pizza-ordered", "consume msvc_assemble pizza-ordered",
                  "publish msvc_assemble pizza-assembled", "consume msvc_bake pizza-assembled",
                  "publish msvc_bake pizza-baked", "consume msvc_delivery pizza-ordered",
                  "consume msvc_delivery pizza-baked", "publish msvc_delivery pizza-delivered",
                  "publish msvc_delivery pizza-pending", "consume msvc_status PIZZA_STATUS"]},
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
        cfg = ws / "cfg" / f"{t['repo']}.toml"
        cfg.write_text(f'[workspace]\nname = "{t["repo"]}"\nversion = "1.0.0"\nroots = ["{dest}"]\n\n'
                       "[engines.contracts]\nenabled = true\n")
        rows.append({"id": t["id"], "prompt": t["prompt"] + FORMAT, "repo": str(dest), "commit": t["commit"],
                     "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()),
                                                                "check", t["id"]])),
                     "mesh_config": str(cfg)})
    (ws / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{ws / 'tasks.json'}: {len(rows)} tasks")


def selftest():
    for t in TASKS:
        good = "\n".join(f"- `{x}`" for x in reversed(t["expected"])) + "\n\n"
        assert verdict(t, good)[0], t["id"]
        assert not verdict(t, "\n".join(t["expected"][1:]))[0], t["id"]
        assert not verdict(t, good + "consumer Extra\n")[0], t["id"]
        assert not verdict(t, "")[0], t["id"]
        assert len(normalise(t["expected"])) == len(t["expected"]), t["id"]
    assert len(ORDER_PREPARED) == 9 and len({t["id"] for t in TASKS}) == len(TASKS)
    assert sorted(t["family"] for t in TASKS) == ["known-name"] * 3 + ["multi-step"] * 3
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
