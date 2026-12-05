#!/usr/bin/env python3
"""Free tool-alone check (protocol step 3), run once with the frozen binary and published before any paid run.

    python3 -I tool_check.py --binary ~/bench-big/mesh-mcp-29271d5 --workspace ~/bench-big/ws-eda \
        --warm-home ~/bench-big/warm-home-eda [--out DIR]

For each task, the calls an agent on the tool would start with (analyze_impact and trace_flow on the task's event, queue,
route or function, largest depth and limit the schemas allow, both directions where it makes sense). The rows of these
questions are not printed by the tool in the answer's format, so the measure is a generous upper bound: MENTION RECALL, the
share of expected rows whose identifying name (the last word; for E6 both the class and the method) appears anywhere in the
tool output. A mention is not an answer: a name can appear for an unrelated reason. Information only, nothing changed after it.

Echo rule (2026-12-03): lines where the tool only repeats the queried name (its `## Impact Matrix for` / `## Flow trace for`
headings and its `No entry matched` lines) are removed before matching. Without it, every E5 "mention" of the first run came
from querying the queue name itself. `--rescore DIR` re-scores the saved E*.md of an earlier `--out DIR` without the binary.
"""
import argparse
import json
import re
import shutil
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[2] / "golden"))
import score_events as se  # noqa: E402
import tasks  # noqa: E402

UP, DOWN = {"direction": "reverse"}, {"direction": "forward"}
CALLS = {
    "E1": [("analyze_impact", {"target": "ORDER_UPDATED", "depth": 5, "limit": 200}),
           ("trace_flow", {"target": "ORDER_UPDATED", **UP})],
    "E2": [("analyze_impact", {"target": "ORDER_FULLY_PAID", "depth": 5, "limit": 200}),
           ("trace_flow", {"target": "ORDER_FULLY_PAID", **UP})],
    "E3": [("analyze_impact", {"target": "PRODUCT_VARIANT_OUT_OF_STOCK", "depth": 5, "limit": 200}),
           ("trace_flow", {"target": "PRODUCT_VARIANT_OUT_OF_STOCK", **UP})],
    "E4": [("trace_flow", {"target": "handle_fully_paid_order", **DOWN}),
           ("analyze_impact", {"target": "handle_fully_paid_order", "depth": 5, "limit": 200})],
    "E5": [("trace_flow", {"target": "POST /v1/events/trigger", **DOWN}),
           ("analyze_impact", {"target": "trigger-handler", "depth": 5, "limit": 200})],
    "E6": [("analyze_impact", {"target": "update-search-index", "depth": 5, "limit": 200}),
           ("trace_flow", {"target": "update-search-index", **UP})],
}


# Second wave: names a T agent would try next (hook, function, queue, event-class and handler spellings).
ALT = {"E1": ["order_updated", "WebhookEventAsyncType.ORDER_UPDATED"],
       "E2": ["order_fully_paid", "handle_fully_paid_order"],
       "E3": ["trigger_product_variant_out_of_stock", "product_variant_out_of_stock"],
       "E4": ["order_fully_paid", "order_charged"],
       "E5": ["process-subscriber", "standard", "ws_socket_queue", "JobTopicNameEnum.WORKFLOW", "EventsController.trigger"],
       "E6": ["ProductEvent", "ProductVariantEvent", "CollectionModificationEvent", "SearchIndexService"]}
for _t, _names in ALT.items():
    for _n in _names:
        CALLS[_t] += [("analyze_impact", {"target": _n, "depth": 5, "limit": 200}),
                      ("trace_flow", {"target": _n, **(DOWN if _t in ("E4", "E5") else UP)})]


ECHO = re.compile(r"^\s*## (?:impact matrix|flow trace) for `|no entry matched `", re.IGNORECASE)


def strip_echo(text):
    """The tool's output without the lines that only repeat the queried name."""
    return "\n".join(line for line in text.splitlines() if not ECHO.search(line))


RESULT_LINE = re.compile(r"^\s*(?:\|(?!\s*:?-)|\d+(?:\.\d+)*\.\s|- )")


def queried(tid):
    """The last dotted segment of every target the check queries for this task, lowercased."""
    return {args["target"].lower().split(".")[-1] for _, args in CALLS[tid]}


def strip_unbound(text):
    """The text without the "Message-like calls the graph did not bind" blocks (added to answers by T89, 2026-12-03): they
    list source lines, not results, and would inflate the noise figure. Names in them still count as mentions."""
    out, skipping = [], False
    for line in text.splitlines():
        if "message-like calls the graph did not bind" in line.lower():
            skipping = True
        elif skipping and not line.strip():
            skipping = False
        if not skipping:
            out.append(line)
    return "\n".join(out)


def score(tid, text):
    """MENTION RECALL as before, plus STRICT recall (rows whose identifying name is one of the task's queried targets are left
    out of both sides: the query itself may have put the name in the output) and a noise figure, result lines per mention
    (table rows, numbered or bulleted lines): an over-approximated graph mentions more by printing more."""
    text = strip_echo(text).lower()
    rows = sorted(tasks.normalise(tasks.expected(tid)))
    hit = [r for r in rows if all(re.search(r"\b" + re.escape(n.lower()) + r"\b", text) for n in names(tid, r))]
    q = queried(tid)
    strict_rows = [r for r in rows if not any(n.lower() in q for n in names(tid, r))]
    strict_hit = [r for r in hit if r in strict_rows]
    lines = sum(1 for line in strip_unbound(text).splitlines() if RESULT_LINE.match(line))
    return {"expected": len(rows), "mentioned": len(hit), "mention_recall": round(len(hit) / len(rows), 3),
            "strict_expected": len(strict_rows), "strict_mentioned": len(strict_hit),
            "strict_recall": round(len(strict_hit) / len(strict_rows), 3) if strict_rows else None,
            "result_lines": lines, "lines_per_mention": round(lines / len(hit), 1) if hit else None,
            "output_chars": len(text), "not_mentioned": [r for r in rows if r not in hit]}


NEXT_PAGE = re.compile(r"repeat the same call with `offset: (\d+)`")
MAX_PAGES = 20


def call_all_pages(session, name, args):
    """Amendment 2026-12-04: follow the tool's own "More hops: repeat the same call with `offset: N`" hint, as an agent
    would, up to MAX_PAGES pages. The first runs read page 1 only."""
    pages = [session.call(name, args)]
    while len(pages) < MAX_PAGES:
        m = NEXT_PAGE.search(pages[-1])
        if not m:
            break
        pages.append(session.call(name, {**args, "offset": int(m.group(1))}))
    return pages


def names(task, row):
    if task == "E6":
        cls_method = row.split()[0]
        return cls_method.split(".")
    return [row.split()[-1].split(".")[-1]]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", type=Path)
    ap.add_argument("--workspace", type=Path)
    ap.add_argument("--warm-home", type=Path)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--rescore", type=Path, help="re-score the E*.md saved by an earlier --out DIR (no binary run)")
    a = ap.parse_args()
    report = {}
    if a.rescore:
        for tid in CALLS:
            report[tid] = score(tid, (a.rescore / f"{tid}.md").read_text())
            print(tid, json.dumps({k: v for k, v in report[tid].items() if k != "not_mentioned"}), flush=True)
        (a.rescore / "tool_check.rescored.json").write_text(json.dumps(report, indent=2) + "\n")
        return
    if not (a.binary and a.workspace and a.warm_home):
        ap.error("--binary, --workspace and --warm-home are required unless --rescore")
    se.CALL_TIMEOUT_S = 600.0
    with tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp) / "h"
        shutil.copytree(a.warm_home, home)  # the shared warm cache is never written to
        ws = a.workspace
        s = se.McpSession(a.binary, ws / "meta" / "eda.toml", ws / "run" / "eda", se.isolated_env(home))
        try:
            for tid, calls in CALLS.items():
                texts, errors = [], []
                for name, args in calls:
                    schema = s.tools[name]["inputSchema"]["properties"]
                    args = {k: v for k, v in args.items() if k in schema}
                    try:
                        texts.extend(call_all_pages(s, name, args))
                    except se.ScorerError as e:
                        errors.append(f"{name}: {str(e)[:160]}")
                report[tid] = {**score(tid, "\n".join(texts)), "errors": errors}
                print(tid, json.dumps({k: v for k, v in report[tid].items() if k != "not_mentioned"}), flush=True)
                if a.out:
                    a.out.mkdir(parents=True, exist_ok=True)
                    (a.out / f"{tid}.md").write_text("\n\n".join(texts))
        finally:
            s.close()
    if a.out:
        (a.out / "tool_check.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
