#!/usr/bin/env python3
"""List what looks like messaging code but that no truth pattern matched: the holes of the cold scan.

The net here is deliberately much WIDER than patterns_*.py (messaging verbs, handler annotations and interfaces,
library imports, dependencies, broker images). A cross-check built from the scanner's own patterns could never see
what they miss. Expect noise: rows are clustered by idiom so a reader judges a cluster, not a line.

A call/annotation/interface line is "covered" when a truth site sits within COVER lines in the same file.

usage: unmatched.py LABEL [--root $BENCH_REPOS_EDA] [--dir CLONE_DIR_NAME] [--out FILE] [--top 40]
"""
import argparse
import json
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import scan_truth  # noqa: E402

COVER = 3
EXAMPLES = 3

VERBS = (r"publish|subscribe|unsubscribe|emit|produce|consume|enqueue|dispatch|broadcast|raise|"
         r"send|listen|addconsumer|addproducer|registerhandler|sendto|sendmessage|publishevent|addsubscription|"
         r"adddomainevent|streambuilder|xadd|xread|lpush|brpop|basicpublish|basicconsume")
CALL = re.compile(rf"(?:\.|->|\b)((?:{VERBS})[A-Za-z0-9_]*)\s*(?:<[^()\n]{{0,120}}>)?\s*\(", re.I)
ANNOTATION = re.compile(r"(?:^\s*|\s)[@\[]\s*([A-Z]\w*(?:Listener|Handler|Subscriber|Subscribe|Consumer|Pattern|Event|Task|"
                        r"Subscription|Processor|Incoming|Outgoing|Channel|Topic|Queue)\w*)\b")
INTERFACE = re.compile(r"\b(I?\w*(?:Consumer|Handler|Subscriber|Listener|Producer|Publisher|Bus))<")
LIBS = (r"kafka|rabbit|amqp|pika|nats|jetstream|pubsub|pub_sub|sqs|sns|servicebus|eventhub|kinesis|eventbridge|pulsar|"
        r"activemq|artemis|jms|mqtt|redis|bull|celery|dramatiq|kombu|masstransit|nservicebus|wolverine|rebus|mediatr|"
        r"watermill|sarama|axon|eventuate|dapr|debezium|eventbus|event-bus|event_bus|eventemitter|temporal|zeromq")
IMPORT = re.compile(rf"^\s*(?:import|from|using|use)\b.*?([\w.\-/@\"]*(?:{LIBS})[\w.\-/\"]*)", re.I)
GO_IMPORT = re.compile(rf'^\s*(?:\w+\s+)?"([\w.\-]+\.[a-z]+/[\w.\-/]*(?:{LIBS})[\w.\-/]*)"', re.I)
DEPENDENCY = re.compile(rf"([\w.\-/@:]*(?:{LIBS})[\w.\-/@]*)", re.I)
MANIFESTS = {"pom.xml", "build.gradle", "build.gradle.kts", "go.mod", "package.json", "requirements.txt", "pyproject.toml",
             "Pipfile", "Directory.Packages.props", "Cargo.toml"}
COMPOSE = re.compile(rf"^\s*image\s*:\s*['\"]?([^\s'\"]*(?:{LIBS})[^\s'\"]*)", re.I)
# the language names of scan_truth.EXT_LANG (".py" is "python"), minus configuration files
CODE_LANGS = set(scan_truth.EXT_LANG.values()) - {"yaml", "props", "proto"}


def wide_hits(name, lang, line):
    """(kind, idiom) for every wide-net match on one line."""
    out = []
    if name in MANIFESTS or name.endswith(".csproj"):
        return [("dependency", m.group(1).lower()) for m in DEPENDENCY.finditer(line)]
    if lang == "yaml":
        m = COMPOSE.search(line)
        return [("broker-image", m.group(1).lower().split("@")[0])] if m else []
    if lang not in CODE_LANGS:
        return []
    imp = IMPORT.search(line) or (GO_IMPORT.search(line) if lang == "go" else None)
    if imp:
        return [("import", imp.group(1).strip('"'))]
    stripped = line.lstrip()
    if stripped.startswith(("//", "*", "#", "/*")) and not stripped.startswith("#["):
        return []
    out += [("call", m.group(1).lower()) for m in CALL.finditer(line)]
    out += [("annotation", m.group(1)) for m in ANNOTATION.finditer(line)]
    out += [("interface", m.group(1)) for m in INTERFACE.finditer(line)]
    return out


def collect(root, covered):
    """clusters: (kind, idiom) -> {count, prod, examples}. covered: {file: [truth line, ...]}."""
    clusters = {}
    for path in scan_truth.walk(root):
        if os.path.islink(path):
            continue
        rel = os.path.relpath(path, root).replace(os.sep, "/")
        name = os.path.basename(rel)
        lang = scan_truth.EXT_LANG.get(os.path.splitext(name)[1].lower())
        if scan_truth.is_vendored(rel) or (lang is None and name not in MANIFESTS and not name.endswith(".csproj")):
            continue
        try:
            if os.path.getsize(path) > scan_truth.MAX_FILE:
                continue
            with open(path, encoding="utf-8", errors="replace") as f:
                lines = f.read().split("\n")
        except OSError:
            continue
        test = scan_truth.is_test(rel)
        near = covered.get(rel, [])
        for i, line in enumerate(lines, 1):
            if len(line) > scan_truth.MAX_LINE:
                continue
            for kind, idiom in wide_hits(name, lang, line):
                if kind in ("call", "annotation", "interface"):
                    if test or any(abs(i - t) <= COVER for t in near):
                        continue
                c = clusters.setdefault((kind, idiom), dict(count=0, files=set(), examples=[]))
                c["count"] += 1
                if rel not in c["files"] and len(c["examples"]) < EXAMPLES:
                    c["examples"].append((rel, i, line.strip()[:160]))
                c["files"].add(rel)
    return clusters


def render(label, clusters, top):
    out = [f"# Unmatched messaging-looking code: {label}", "",
           "Wider than the truth patterns on purpose: judge each cluster. A real producer/consumer idiom here is a hole",
           "in the truth (add a pattern row, regenerate truth/, note it).", ""]
    titles = [("dependency", "Messaging dependencies (manifests)"), ("broker-image", "Broker images (yaml)"),
              ("import", "Library imports"), ("annotation", "Annotations / attributes with no truth site nearby"),
              ("interface", "Generic handler/bus interfaces with no truth site nearby"),
              ("call", "Calls with no truth site nearby")]
    for kind, title in titles:
        rows = sorted(((k[1], v) for k, v in clusters.items() if k[0] == kind), key=lambda r: (-r[1]["count"], r[0]))
        if not rows:
            continue
        out += [f"## {title}", ""]
        for idiom, c in rows[:top]:
            out.append(f"- `{idiom}` x{c['count']} in {len(c['files'])} file(s)")
            if kind in ("annotation", "interface", "call"):
                out += [f"  - `{rel}:{n}` `{text.replace('`', chr(39))}`" for rel, n, text in c["examples"]]
        if len(rows) > top:
            out.append(f"- CUT: {len(rows) - top} more clusters not shown (raise --top)")
        out.append("")
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("label")
    ap.add_argument("--root", default=os.environ.get("BENCH_REPOS_EDA", os.path.expanduser("~/.cache/mesh-bench/eda")))
    ap.add_argument("--dir", help="clone directory name when it differs from the label")
    ap.add_argument("--out")
    ap.add_argument("--top", type=int, default=40)
    a = ap.parse_args()
    root = os.path.join(a.root, a.dir or a.label)
    covered = {}
    for s in json.load(open(HERE / "truth" / f"{a.label}.json"))["sites"]:
        covered.setdefault(s[0], []).append(s[1])
    clusters = collect(root, covered)
    out = Path(a.out) if a.out else HERE / "work" / f"{a.label}.unmatched.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render(a.label, clusters, a.top) + "\n")
    print(f"{out}: {len(clusters)} clusters")


if __name__ == "__main__":
    main()
