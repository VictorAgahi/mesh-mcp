#!/usr/bin/env python3
"""Gate 2 of the `ask_mesh` prototype (see GATE.md): compares it with `trace_flow`, no agent.

usage: verify.py --binary <mesh-mcp built with --features ask-mesh> [--corpus ~/bench-repos-eda] [--out report.json]
"""
import argparse
import json
import re
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
sys.path.insert(0, str(REPO / "scripts" / "golden"))
import score_events as S  # noqa: E402

EITHER_ROLE = {"digital-restaurant", "spring-cloud-stream-samples"}
PER_REPO = 8
SECRETISH = re.compile(r"://[^/\s'\"]+:[^/\s'\"@]+@|sk_live_|ghp_[A-Za-z0-9]{20}|AKIA[0-9A-Z]{16}|-----BEGIN")
LOC = re.compile(r"`([^`]*?):(\d+)`")


def golden_workspaces():
    for f in sorted((REPO / "tests" / "golden" / "events").glob("*.expected.yaml")):
        g = S.load_golden(f)
        queries = sorted({(c["entry"]["value"], c.get("direction", "forward"))
                          for c in g.get("chains") or [] if c["entry"].get("kind", "topic") == "topic"})
        if queries:
            root = (REPO / g["root"]).resolve()
            yield "golden:" + g["corpus"], g, root, (root / g["config"]) if g.get("config") else None, queries


def corpus_workspaces(corpus):
    for f in sorted((REPO / "scripts" / "bench" / "eda" / "truth").glob("*.json")):
        truth = json.loads(f.read_text())
        roles = {}
        for s in truth["sites"]:
            if not s[5] and s[2] in ("producer", "consumer") and s[4]:
                roles.setdefault(str(s[4]), set()).add(s[2])
        name = truth["name"]
        names = sorted(n for n, r in roles.items() if len(r) == 2 or name in EITHER_ROLE)[:PER_REPO]
        root = corpus / name
        if names and root.is_dir():
            yield name, {"corpus": name}, root.resolve(), None, [(n, d) for n in names for d in ("forward", "reverse")]


def rel(path):
    # multi-root answers write "<root label> <path>"; compare the relative path.
    return path.rsplit(" ", 1)[-1]


def trace_sites(pages):
    """(path, line) of every step line of trace_flow, without the enclosing-callable location."""
    out = set()
    for line in pages.splitlines():
        if re.match(r"(\d+\. |- \d[\d.]* |consume |produce |route |cron |handler )", line):
            line = re.sub(r", in `[^`]*` \(`[^`]*`\)", "", line)
            # a file has an extension; a topic such as `chain:0` does not.
            out |= {(rel(p), int(n)) for p, n in LOC.findall(line) if "." in p}
    return out


def ask_sites(answer):
    files = dict(re.findall(r"^F(\d+) (.+)$", answer, re.M))
    out = set()
    for line in answer.splitlines():
        if line.startswith("  also at: ") or re.match(r"  copy \d+: ", line):
            refs = line.split(": ", 1)[1]
        elif re.match(r"  (consume|produce|call|called by|route|cron|handler) `", line):
            refs = line.split(" | ")[0]
        else:
            continue
        for n, lines in re.findall(r"\bF(\d+):([\d,]+)", refs):
            out |= {(rel(files[n]), int(x)) for x in lines.split(",")}
    return out


def check_extracts(answer, root_dirs, stats):
    files = dict(re.findall(r"^F(\d+) (.+)$", answer, re.M))
    for line in answer.splitlines():
        m = re.match(r"  (consume|produce|call|called by|route|cron|handler) `([^`]*)`.*? F(\d+):(\d+).*?(?: \| `(.*?)`(?: ; topic line `(.*)` \(:(\d+)\))?| \| \(line not read\))$", line)
        if not m:
            if re.match(r"  (consume|produce|call|called by|route|cron|handler) `", line):
                stats["unparsed"].append(line)
            continue
        verb, name, fid, no, code, above, above_no = m.groups()
        if above is not None:
            stats["above"] += 1
            stats["above_checked"].append((fid, above_no, above, files, root_dirs))
        if code is None:
            stats["not_read"] += 1
            continue
        stats["extracts"] += 1
        if "REDACTED" in code or code.startswith("(line withheld"):
            stats["masked"].add(f"{rel(files[fid])}:{no} {code}")
            continue
        if verb == "consume":
            stats["consume"] += 1
            topic = name.split(" (")[0].split(":", 1)[-1]
            lacking = topic.casefold() not in code.casefold()
            stats["consume_without_topic"] += lacking
            stats["consume_still_without_topic"] += lacking and above is None
        wanted = code[:-3] if code.endswith("...") else code
        ok = False
        for d in root_dirs:
            p = d / rel(files[fid])
            if p.is_file():
                src = p.read_text(errors="replace").splitlines()
                if int(no) <= len(src) and src[int(no) - 1].strip().replace("`", "'").startswith(wanted):
                    ok = True
        if not ok:
            stats["wrong"].append(f"{files[fid]}:{no} {code}")


def all_pages(session, args):
    """Every ask_mesh page and every expand it points to."""
    first = session.call("ask_mesh", args)
    pages, offset = [first], 0
    while True:
        m = re.search(r"PARTIAL: .*Next: same call with `offset: (\d+)`", pages[-1])
        if not m or int(m.group(1)) <= offset:
            break
        offset = int(m.group(1))
        pages.append(session.call("ask_mesh", dict(args, offset=offset)))
    expands = []
    for n in sorted({int(x) for p in pages for x in re.findall(r"with `expand: (\d+)`", p)}):
        off = 0
        while True:
            text = session.call("ask_mesh", dict(args, expand=n, **({"offset": off} if off else {})))
            expands.append(text)
            m = re.search(r"More copies: same call with `offset: (\d+)`", text)
            if not m or int(m.group(1)) <= off:
                break
            off = int(m.group(1))
    return pages, expands


def rss_kb(session):
    return int(subprocess.run(["ps", "-o", "rss=", "-p", str(session.proc.pid)], capture_output=True, text=True).stdout or 0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--corpus", default=str(Path.home() / "bench-repos-eda"))
    ap.add_argument("--out")
    a = ap.parse_args()
    rows, fails = [], []
    stats = {"above": 0, "above_checked": [], "extracts": 0, "not_read": 0, "consume": 0, "consume_still_without_topic": 0, "consume_without_topic": 0, "wrong": [], "unparsed": [], "masked": set()}
    rss = []
    for name, golden, root, config, queries in [*golden_workspaces(), *corpus_workspaces(Path(a.corpus).expanduser())]:
        with tempfile.TemporaryDirectory(dir="/tmp" if sys.platform == "linux" else None) as home:
            env = S.isolated_env(home)
            cfg = S.corpus_config(golden, root, home, config)
            root_dirs = [root] + [p for p in root.rglob("*") if p.is_dir() and config and p.name != "node_modules"]
            answers, traced, rss_pair = [], {}, []
            for run in ("trace", "ask", "ask-again"):
                session = S.McpSession(a.binary, cfg, root, env)
                try:
                    out = []
                    for event, direction in queries:
                        if run == "trace":
                            args = {"target": event, "direction": direction, "entry_kind": "topic"}
                            t0 = time.perf_counter()
                            first = session.call("trace_flow", args)
                            ms = (time.perf_counter() - t0) * 1000
                            pages, offset = [first], 0
                            while True:
                                m = re.search(r"More hops:.*?offset:\s*(\d+)", pages[-1])
                                if not m or int(m.group(1)) <= offset:
                                    break
                                offset = int(m.group(1))
                                pages.append(session.call("trace_flow", dict(args, offset=offset)))
                            traced[(event, direction)] = (pages, ms)
                        else:
                            args = {"event": event, "direction": direction}
                            t0 = time.perf_counter()
                            session.call("ask_mesh", args)
                            ms = (time.perf_counter() - t0) * 1000
                            out.append((all_pages(session, args), ms))
                    if run != "ask-again":
                        rss_pair.append(rss_kb(session))
                    if run != "trace":
                        answers.append(out)
                finally:
                    session.close()
            rss.append((name, *rss_pair))
            for (event, direction), (one, ms), (two, _) in zip(queries, answers[0], answers[1]):
                pages, expands = one
                tpages, tms = traced[(event, direction)]
                ttext, first = "\n".join(tpages), pages[0]
                key = f"{name} {direction} {event}"
                if one != two:
                    fails.append((5, key, "answers differ between processes"))
                if len(first.encode()) > 5500:
                    fails.append((1, key, f"{len(first.encode())} bytes"))
                want = trace_sites(ttext)
                got = set().union(*(ask_sites(x) for x in pages + expands))
                if want - got:
                    fails.append((2, key, f"{len(want - got)}/{len(want)} lost, ex {sorted(want - got)[:3]}"))
                for x in pages + expands:
                    check_extracts(x, root_dirs, stats)
                    if SECRETISH.search(x):
                        fails.append((6, key, SECRETISH.search(x).group(0)[:12] + "..."))
                m = re.search(r"(\d+) hop\(s\), (\d+) distinct", first)
                hops, seqs = (int(m.group(1)), int(m.group(2))) if m else (0, 0)
                shown = len(re.findall(r"^S\d+ \(level", first, re.M))
                for x in pages:
                    if re.search(r"^  -> .*CUT", x, re.M) and "WALK CUT" not in x:
                        fails.append((4, key, "a CUT line without WALK CUT in the limits"))
                if shown < seqs and "PARTIAL" not in first:
                    fails.append((4, key, "sequences left out without PARTIAL"))
                # trace_flow prints "Depth limit reached: 0" when nothing is left: no bound.
                bound = re.search(r"\*\*(Depth limit|Call depth limit|Fan-out limit|Hop limit) reached(?!\*\*: 0 )", tpages[0]) or "fan_out)" in tpages[0].split("\n###")[0]
                if bound and "WALK CUT" not in first:
                    fails.append((4, key, "trace_flow bound not announced"))
                rows.append({"key": key, "hops": hops, "sequences": seqs, "shown": shown, "ask_first": len(first.encode()),
                             "trace_first": len(tpages[0].encode()), "trace_all": sum(len(p.encode()) for p in tpages),
                             "ask_calls_all": len(pages) + len(expands), "trace_calls_all": len(tpages),
                             "ask_all": sum(len(p.encode()) for p in pages + expands), "sites": len(want),
                             "sites_first": len(want & ask_sites(first)), "ask_ms": ms, "trace_ms": tms,
                             "unlisted_copies": "NOT listed" in first})
        print(f"{name}: {len(queries)} queries", file=sys.stderr)
    for fid, no, code, files, dirs in stats["above_checked"]:
        wanted = code[:-3] if code.endswith("...") else code
        if "REDACTED" in code:
            continue
        if not any(int(no) <= len(src := (d / rel(files[fid])).read_text(errors="replace").splitlines()) and src[int(no) - 1].strip().replace("`", "'").startswith(wanted)
                   for d in dirs if (d / rel(files[fid])).is_file()):
            stats["wrong"].append(f"above {files[fid]}:{no} {code}")
    for w in stats["wrong"]:
        fails.append((3, "extract", w))
    for w in stats["unparsed"][:20]:
        fails.append((3, "unparsed step line", w))
    ratio = [b / a_ for a_, b in ((r[1], r[2]) for r in rss) if a_]
    summary = {
        "queries": len(rows), "with_hops": sum(r["hops"] > 0 for r in rows),
        "max_ask_first": max(r["ask_first"] for r in rows),
        "median_ms": {"ask": statistics.median(r["ask_ms"] for r in rows), "trace": statistics.median(r["trace_ms"] for r in rows)},
        "max_rss_ratio": max(ratio) if ratio else None,
        "extracts": stats["extracts"], "not_read": stats["not_read"], "masked": sorted(stats["masked"]),
        "consume_proofs": stats["consume"], "consume_proofs_without_topic": stats["consume_without_topic"], "topic_found_elsewhere": stats["above"], "consume_proofs_still_without_topic": stats["consume_still_without_topic"],
        "fails_by_gate": {g: sum(f[0] == g for f in fails) for g in sorted({f[0] for f in fails})},
    }
    if a.out:
        Path(a.out).write_text(json.dumps({"summary": summary, "fails": fails, "rows": rows, "rss": rss}, indent=1))
    print(json.dumps(summary, indent=1))
    for f in fails[:40]:
        print("FAIL gate", *f)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
