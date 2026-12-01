#!/usr/bin/env python3
"""Applies the frozen decision rule of README.md to a results file. No judgement left to the reader.

    report.py RESULTS.jsonl [--transcripts DIR]     (transcripts: <session_id>.jsonl, default ~/.claude/projects/*/)
    report.py --selftest
"""
import argparse
import glob
import json
import os
import statistics as st
import sys
from pathlib import Path

COVERED = ("K1", "G1", "C1")
UNCOVERED = "E1"
TASKS = ("E1", "K1", "G1", "C1")
SEARCH = {"Grep", "Glob", "Read", "Bash"}
MESH = "mcp__mesh-mcp__"


def tool_names(session_id, transcripts):
    pattern = os.path.join(transcripts or os.path.expanduser("~/.claude/projects/*"), f"{session_id}.jsonl")
    files = glob.glob(pattern)
    if not files:
        return None
    names, seen = [], set()
    for line in Path(files[0]).read_text().splitlines():
        try:
            content = (json.loads(line).get("message") or {}).get("content")
        except ValueError:
            continue
        for b in content if isinstance(content, list) else []:
            if isinstance(b, dict) and b.get("type") == "tool_use" and b.get("id") not in seen:
                seen.add(b["id"])
                names.append(b["name"])
    return names


def searches(row, transcripts, after_mesh):
    """Search or read calls of a run: all of them (arm A), or those after the first MeshMCP call."""
    names = tool_names(row["session_id"], transcripts)
    if names is None:
        raise SystemExit(f"no transcript for session {row['session_id']} ({row['task']} {row['arm']} {row['rep']})")
    if after_mesh:
        first = next((i for i, n in enumerate(names) if n.startswith(MESH)), None)
        names = names[first + 1:] if first is not None else names
    return sum(n in SEARCH for n in names)


def cell(rows, task, arm):
    return [r for r in rows if r["task"] == task and r["arm"] == arm and r.get("status") == "ok"]


def lower_separated(d, a, key):
    dv, av = [r[key] for r in d], [r[key] for r in a]
    return st.median(dv) < st.median(av), max(dv) < min(av)


def decide(rows, transcripts=None, tasks=TASKS, covered=COVERED):
    """(verdict, lines); verdict None when a cell is incomplete (the rule then gives none)."""
    out, ok = [], True
    def check(name, passed, detail):
        nonlocal ok
        ok &= passed
        out.append(f"{'PASS' if passed else 'FAIL'}  {name}: {detail}")
    need = {(t, a) for t in tasks for a in "AD"}
    missing = sorted(f"{t}/{a}" for t, a in need if len(cell(rows, t, a)) < 3)
    if missing:
        return None, [f"INCOMPLETE: fewer than 3 ok runs in {', '.join(missing)}: no verdict"]
    succ = {t: (sum(bool(r["success"]) for r in cell(rows, t, "D")), sum(bool(r["success"]) for r in cell(rows, t, "A"))) for t in tasks}
    check("(a) success of D not below A on every task", all(d >= a for d, a in succ.values()),
          ", ".join(f"{t} D {d}/3 A {a}/3" for t, (d, a) in succ.items()))
    sd = sum(st.median(searches(r, transcripts, True) for r in cell(rows, t, "D")) for t in tasks)
    sa = sum(st.median(searches(r, transcripts, False) for r in cell(rows, t, "A")) for t in tasks)
    check("(b) searches and reads left after the ask_mesh call (D) below those of A", sd < sa, f"D {sd} vs A {sa}")
    wins = []
    for t in covered:
        (c1, c2), (w1, w2) = (lower_separated(cell(rows, t, "D"), cell(rows, t, "A"), k) for k in ("cost_usd", "wall_s"))
        if c1 and w1 and c2 and w2:
            wins.append(t)
    check("(c) cost AND wall time lower with separated ranges on at least 2 of K1, G1, C1 (all of them when fewer are complete)", len(wins) >= min(2, len(covered)),
          f"won on {', '.join(wins) or 'none'}")
    ratio = {t: st.median(r["cost_usd"] for r in cell(rows, t, "D")) / st.median(r["cost_usd"] for r in cell(rows, t, "A")) for t in tasks}
    check("(d) the uncovered task E1 costs at most 1.5 x A in D", ratio[UNCOVERED] <= 1.5, f"{ratio[UNCOVERED]:.2f}")
    check("(e) no task costs more than 1.5 x A in D", max(ratio.values()) <= 1.5,
          ", ".join(f"{t} {v:.2f}" for t, v in ratio.items()))
    verdict = ok
    extra = []
    if all(len(cell(rows, t, "E")) >= 3 for t in tasks):
        d = sum(st.median(r["cost_usd"] for r in cell(rows, t, "D")) for t in tasks)
        e = sum(st.median(r["cost_usd"] for r in cell(rows, t, "E")) for t in tasks)
        extra.append(f"{'PASS' if d < e else 'FAIL'}  (f) ask_mesh forced (D) cheaper than trace_flow forced (E): D ${d:.3f} vs E ${e:.3f} (sum of medians)")
        verdict &= d < e
    else:
        extra.append("n/a   (f) arm E incomplete")
        verdict = False
    used = sum(1 for r in rows if r["arm"] == "C" and r.get("status") == "ok" and any(
        n.endswith("ask_mesh") for n in (tool_names(r["session_id"], transcripts) or [])))
    total = len([r for r in rows if r["arm"] == "C" and r.get("status") == "ok"])
    extra.append(f"info  arm C (ask_mesh with the instruction, no forcing): ask_mesh called in {used}/{total} runs; "
                 "0 means the instruction must be rewritten before any release, not that the tool failed")
    return verdict, out + extra


def selftest():
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        rows = []
        def add(task, arm, rep, cost, wall, names, ok=True):
            sid = f"{task}-{arm}-{rep}"
            (Path(d) / f"{sid}.jsonl").write_text("\n".join(json.dumps({"message": {"content": [
                {"type": "tool_use", "id": f"{sid}-{i}", "name": n}]}}) for i, n in enumerate(names)))
            rows.append({"task": task, "arm": arm, "rep": rep, "status": "ok", "success": ok, "cost_usd": cost,
                         "wall_s": wall, "session_id": sid})
        for t in TASKS:
            for rep in range(3):
                add(t, "A", rep, 0.20 + rep * 0.01, 60 + rep, ["Grep", "Read", "Read", "Bash"])
                add(t, "D", rep, 0.10 + rep * 0.01, 30 + rep, [MESH + "ask_mesh", "Read"])
                add(t, "E", rep, 0.15, 40, [MESH + "trace_flow", "Read", "Read"])
                add(t, "C", rep, 0.2, 60, ["Grep"])
        ok, lines = decide(rows, d)
        assert ok, lines
        for r in rows:
            if r["task"] == "G1" and r["arm"] == "D":
                r["cost_usd"], r["wall_s"] = 0.22, 90  # D loses on G1: only K1 and C1 are left, still 2 of 3
        assert decide(rows, d)[0]
        for r in rows:
            if r["task"] == "K1" and r["arm"] == "D":
                r["cost_usd"] = 0.5  # now K1 loses too: (c) and (e) fail
        ok, lines = decide(rows, d)
        assert not ok and sum(l.startswith("FAIL") for l in lines) >= 2, lines
        assert not decide([r for r in rows if r["arm"] != "E"], d)[0]
        assert not decide([r for r in rows if r["task"] != "E1"], d)[0]
    print("selftest ok")


def table(rows, transcripts):
    lines = ["task arm  n  ok  cost median [min-max]      wall median [min-max]   calls  mesh  reads/searches after first mesh call"]
    for t in TASKS:
        for a in "ACDE":
            c = cell(rows, t, a)
            if not c:
                continue
            f = lambda k: (st.median(r[k] for r in c), min(r[k] for r in c), max(r[k] for r in c))
            (cm, c0, c1), (wm, w0, w1) = f("cost_usd"), f("wall_s")
            tc, mc = st.median(r["tool_calls"] for r in c), st.median(r["mesh_tool_calls"] for r in c)
            s_ = st.median(searches(r, transcripts, a != "A") for r in c)
            lines.append(f"{t}   {a}    {len(c)}  {sum(bool(r['success']) for r in c)}/{len(c)} ${cm:.3f} [{c0:.3f}-{c1:.3f}]   {wm:5.0f}s [{w0:.0f}-{w1:.0f}]   {tc:4.0f}   {mc:3.0f}   {s_:.0f}")
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results", nargs="?")
    ap.add_argument("--transcripts")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--partial", action="store_true",
                    help="apply the criteria to the tasks whose A and D cells are complete: NOT the frozen verdict")
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    rows = [json.loads(l) for l in Path(a.results).read_text().splitlines() if l.strip()]
    print("\n".join(table(rows, a.transcripts)) + "\n")
    ok, lines = decide(rows, a.transcripts)
    print("\n".join(lines))
    if ok is None:
        print("\nVERDICT: NONE (incomplete cells; the frozen rule gives no verdict)")
    else:
        print("\nVERDICT:", "GO (integrate ask_mesh in 9.0.0)" if ok else "NO GO (do not expose; keep the size gains on trace_flow)")
    if a.partial:
        done = tuple(t for t in TASKS if all(len(cell(rows, t, x)) >= 3 for x in "ADE"))
        ok2, lines2 = decide(rows, a.transcripts, done, tuple(t for t in COVERED if t in done))
        print(f"\nPARTIAL, tasks {', '.join(done)} only, NOT the frozen verdict (C1 and part of the cells are missing):")
        print("\n".join(lines2))
        print("partial reading:", {None: "none", True: "all criteria hold", False: "at least one criterion fails"}[ok2])
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
