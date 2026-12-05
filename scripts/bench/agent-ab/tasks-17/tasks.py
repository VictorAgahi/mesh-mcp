#!/usr/bin/env python3
"""The frozen grep-weak A/B task set (backlog 17): three questions whose topic names are not written at the site.

Each task is one public repository (or one sample directory of it) at a pinned commit, copied by `prepare` into its own
one-commit git repository. Truth: sources read at the pinned commit, never asked of mesh-mcp (evidence per item:
README.md). Used for arm A (no tool) against arm F (the prompt names MeshMCP): what the tool is worth once used.

    tasks.py prepare WORKSPACE [--clones DIR ...]   copies, one mesh config per copy (cfg/), tasks.json
    tasks.py check TASK [ANSWER_FILE]               exit 0 when ANSWER.txt is exactly the expected set
    tasks.py selftest

Keep this file outside the task repositories: it holds the answers.
"""
import argparse
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

CLONES = [Path.home() / "bench-repos-eda"]

FORMAT = (" Answer by creating a file named ANSWER.txt in the current directory, one item per line, nothing else in the"
          " file (no header, no explanation). Do not modify anything else in the repository.")

TASKS = [
    {"id": "T1", "clone": "python-kafka-microservices", "commit": "506301a8437d1a5df7e1e1346bfdde7a9d59d144", "subdir": "",
     "prompt": "In this repository, every Python entry point under `app/` (the web app and each `msvc_*.py` worker) talks "
               "to Kafka. For each one, list every Kafka topic it produces to and every topic it subscribes to, using the "
               "topic name as it exists on the broker. One line per pair, format `<file> produce <topic>` or "
               "`<file> consume <topic>`, nothing else. Answer from the code, not the documentation.",
     "expected": ["webapp.py produce pizza-ordered", "msvc_assemble.py consume pizza-ordered",
                  "msvc_assemble.py produce pizza-assembled", "msvc_bake.py consume pizza-assembled",
                  "msvc_bake.py produce pizza-baked", "msvc_delivery.py consume pizza-ordered",
                  "msvc_delivery.py consume pizza-baked", "msvc_delivery.py produce pizza-delivered",
                  "msvc_delivery.py produce pizza-pending", "msvc_status.py consume PIZZA_STATUS"]},
    {"id": "T2", "clone": "kafka-for-developers-using-spring-boot", "commit": "c617a03d377f72fa63f191be2517dee22099c141",
     "subdir": "",
     "prompt": "This repository has two Spring Boot applications. With the default profile, list every Kafka topic each "
               "application actually reads from, and every topic it can write to at runtime, including writes that only "
               "happen when processing a record fails. Count only code that is active (registered as a Spring bean, or "
               "reachable from a registered bean); ignore disabled or commented-out classes. One line per pair, format "
               "`<application-dir> consume <topic>` or `<application-dir> publish <topic>`, nothing else.",
     "expected": ["library-events-producer publish library-events", "library-events-consumer consume library-events",
                  "library-events-consumer consume library-events.RETRY",
                  "library-events-consumer publish library-events.RETRY",
                  "library-events-consumer publish library-events.DLT"]},
    {"id": "T3", "clone": "spring-cloud-stream-samples", "commit": "2ff1168833cfcab14d2251219dad15a8919c1672",
     "subdir": "kafka-e2e-kotlin-sample",
     "prompt": "In this repository, creating a customer and then an order for that customer ends with a shipment record "
               "on Kafka. For each of the three services, list every Kafka topic it writes to or reads from, one line per "
               "pair, format `<service-dir> produce <topic>` or `<service-dir> consume <topic>`, nothing else. Application "
               "topics only: leave out the internal changelog and repartition topics Kafka Streams creates by itself.",
     "expected": ["customer-service produce customer", "order-service produce order", "shipping-service consume customer",
                  "shipping-service consume order", "shipping-service produce order"]},
]


def normalise(lines):
    """Case is kept: topic names are case-sensitive on the broker (PIZZA_STATUS). The first word is reduced to its last
    path component (`app/webapp.py`, `./order-service/` name the same file or directory); `publish` reads as `produce`."""
    out = set()
    for line in lines:
        words = line.strip().lstrip("-*").replace("`", "").split()
        if words:
            words[0] = words[0].rstrip("/").rsplit("/", 1)[-1]
            if len(words) > 1 and words[1] == "publish":  # the same verb: a T2 answer written with T1's word is not wrong
                words[1] = "produce"
            out.add(" ".join(words))
    return out


def verdict(task, text):
    want, got = normalise(task["expected"]), normalise(text.splitlines())
    return want == got, sorted(want - got), sorted(got - want)


def git(repo, *args, env=None):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
                          env=env).stdout.strip()


def copy(source, dest, task):
    """The pinned tree (or one directory of it) as a one-commit repository; asserts the tree is the upstream one."""
    dest.mkdir(parents=True)
    spec = f"{task['commit']}:{task['subdir']}" if task["subdir"] else task["commit"]
    archive = subprocess.Popen(["git", "-C", str(source), "archive", spec], stdout=subprocess.PIPE)
    subprocess.run(["tar", "-x", "-C", str(dest)], stdin=archive.stdout, check=True)
    if archive.wait():
        sys.exit(f"error: git archive failed for {task['id']}")
    ident = {k: v for n in ("AUTHOR", "COMMITTER") for k, v in
             ((f"GIT_{n}_NAME", "ab-copy"), (f"GIT_{n}_EMAIL", "ab-copy@invalid"), (f"GIT_{n}_DATE", "2000-01-01T00:00:00Z"))}
    env = {**os.environ, **ident, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    git(dest, "init", "-q", "-b", "main", env=env)
    git(dest, "add", "-A", "-f", env=env)
    git(dest, "commit", "-q", "-m", f"copy of {task['clone']} {task['subdir'] or '.'} at {task['commit']}", env=env)
    upstream = git(source, "rev-parse", f"{spec}^{{tree}}" if not task["subdir"] else spec)
    if git(dest, "rev-parse", "HEAD^{tree}") != upstream:
        sys.exit(f"error: {task['id']}: tree differs from upstream {upstream}")
    return git(dest, "rev-parse", "HEAD")


def prepare(workspace, clones):
    ws = Path(workspace).resolve()
    rows = []
    for t in TASKS:
        source = next((d / t["clone"] for d in clones if (d / t["clone"] / ".git").exists()), None)
        if source is None:
            sys.exit(f"error: no clone of {t['clone']} in {', '.join(map(str, clones))}")
        dest = ws / t["id"].lower()
        if dest.exists():
            sys.exit(f"error: {dest} exists (the workspace is rebuilt from scratch)")
        commit = copy(source, dest, t)
        cfg = ws / "cfg" / f"{t['id'].lower()}.toml"  # one root: the copy (run.py indexes a single repo by its config)
        cfg.parent.mkdir(exist_ok=True)
        cfg.write_text(f'[workspace]\nname = "{t["id"].lower()}"\nversion = "1.0.0"\nroots = [{json.dumps(str(dest))}]\n\n'
                       "[engines.contracts]\nenabled = true\n")
        rows.append({"id": t["id"], "prompt": t["prompt"] + FORMAT, "repo": str(dest), "commit": commit, "mesh_config": str(cfg),
                     "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()), "check",
                                                               t["id"]]))})
    (ws / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{ws / 'tasks.json'}: {len(rows)} tasks")


def selftest():
    for t in TASKS:
        good = "\n".join(f"- `{x}`" for x in reversed(t["expected"])) + "\n\n"
        assert verdict(t, good)[0], t["id"]
        assert not verdict(t, "\n".join(t["expected"][1:]))[0], t["id"]
        assert not verdict(t, good + "x produce extra\n")[0], t["id"]
        assert not verdict(t, "")[0], t["id"]
        assert len(normalise(t["expected"])) == len(t["expected"]), t["id"]
        assert "mesh" not in t["prompt"].lower(), t["id"]
        assert len(t["commit"]) == 40, t["id"]
    t1 = TASKS[0]
    assert not verdict(t1, "\n".join(t1["expected"]).replace("PIZZA_STATUS", "pizza_status"))[0]  # case is the wire name
    assert verdict(t1, "\n".join("app/" + x for x in t1["expected"]))[0]  # a path names the same file
    assert verdict(TASKS[1], "\n".join(TASKS[1]["expected"]).replace("publish", "produce"))[0]
    assert verdict(TASKS[2], "\n".join("./" + x.replace(" ", "/ ", 1) for x in TASKS[2]["expected"]))[0]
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
