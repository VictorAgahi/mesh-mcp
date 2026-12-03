#!/usr/bin/env python3
"""Free check, no agent and no API call: what does mesh-mcp alone (analyze_impact over stdio, `run --standalone`,
isolated HOME) reconstruct of each expected answer on the SPLIT workspace made by `tasks.py prepare`?

    python3 -I tool_check.py --binary PATH/mesh-mcp --workspace ~/bench-ws/multi2/ws [--json OUT]

For every event class named in an expected answer, one `analyze_impact` call (depth 1). The tool rows are turned into
the answer a reader would write by copying them (producer rows -> `publish`, consumer rows -> `handle`, the repository
being the row's root) and scored with the task's own `tasks.verdict`. Information only, not a gate: nothing in the tasks
was chosen or changed after this run.
"""
import argparse
import json
import re
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[2] / "golden"))
import score_events as se  # noqa: E402
import tasks  # noqa: E402

ROW = re.compile(r"^\|\s*\d+\s*\|[^|]*\|\s*(\w+)\s*\|[^|]*\|\s*`?([^`|]+?)`?\s*\|", re.M)


def classes(task):
    return sorted({w for item in task["expected"] for w in item.split() if re.search(r"(Event|Notification)$", w)})


def tool_rows(session, cls):
    """{role: set(root)} from one analyze_impact table; depth 1, tests excluded."""
    text = session.call("analyze_impact", {"target": cls, "depth": 1, "limit": 200, "include_tests": False})
    out = {"producer": set(), "consumer": set()}
    for role, root in ROW.findall(text):
        if role in out and root != "—":
            out[role].add(root)
    return out


def derived_answer(task, rows):
    """The lines a reader copying the tool output would write for this task."""
    lines = []
    for cls, r in rows.items():
        if task["mode"] == "exact":
            lines += [f"{p} {cls} {c}" for p in sorted(r["producer"]) for c in sorted(r["consumer"]) if p != c]
        else:
            lines += [f"{cls} publish {p}" for p in sorted(r["producer"])] + [f"{cls} handle {c}" for c in sorted(r["consumer"])]
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True, type=Path)
    ap.add_argument("--workspace", required=True, type=Path)
    ap.add_argument("--json", type=Path)
    a = ap.parse_args()
    report = {}
    with tempfile.TemporaryDirectory() as home:
        env = se.isolated_env(home)
        for system in tasks.SYSTEMS:
            ids = [t for t in tasks.TASKS if t["system"] == system]
            cfg = a.workspace / "cfg" / f"{ids[0]['id'].lower()}.toml"
            session = se.McpSession(a.binary, cfg, a.workspace / system, env)
            try:
                cache = {}
                for t in ids:
                    rows = {c: cache.setdefault(c, tool_rows(session, c)) for c in classes(t)}
                    want = tasks.normalise(t["expected"])
                    got = tasks.normalise(derived_answer(t, rows))
                    ok, detail = tasks.verdict(t, "\n".join(derived_answer(t, rows)))
                    report[t["id"]] = {"expected": len(want), "found": len(want & got), "tool_lines": len(got),
                                       "not_expected": len(got - want), "queries": len(rows), "passes": ok,
                                       **{k: detail[k] for k in ("precision", "recall", "f1") if k in detail}}
                    if t["mode"] == "exact":  # the consumer side alone (publisher unknown) is still a partial lead
                        report[t["id"]]["consumer_side_found"] = sum(
                            1 for pub, ev, con in map(str.split, t["expected"])
                            if con.lower() in {x.lower() for x in rows[ev]["consumer"]})
            finally:
                session.close()
    for k, v in report.items():
        print(k, json.dumps(v))
    if a.json:
        a.json.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
