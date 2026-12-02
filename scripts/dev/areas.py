#!/usr/bin/env python3
"""Map changed files (stdin, one per line) to areas (areas.json) and print one line per test to run:
`AREA<TAB>PLAYBOOK<TAB>TEST`. A file claimed by a non-fallback area is not sent to the fallbacks."""
import json
import re
import sys
from pathlib import Path


def rx(glob):
    out, i = "", 0
    while i < len(glob):
        if glob.startswith("**", i):
            out += ".*"; i += 2
        elif glob[i] == "*":
            out += "[^/]*"; i += 1
        else:
            out += re.escape(glob[i]); i += 1
    return re.compile(out + r"\Z")


def main():
    cfg = json.loads((Path(__file__).with_name("areas.json")).read_text())
    files = [l.strip() for l in sys.stdin if l.strip()]
    hits = {}  # (area, playbook) -> ordered tests
    for f in files:
        m = re.match(r"crates/([^/]+)/tests/([^/]+)\.rs\Z", f)
        if m:
            hits.setdefault(("tests", ""), []).append(f"{m.group(1)}:{m.group(2)}")
        claimed = False
        for a in cfg["areas"]:
            if a.get("fallback") and claimed:
                continue
            if any(rx(g).match(f) for g in a["globs"]):
                claimed = claimed or not a.get("fallback")
                t = hits.setdefault((a["name"], a["playbook"]), [])
                t += [x for x in a["tests"] if x not in t]
    seen = set()
    for (name, pb), tests in hits.items():
        for t in tests:
            if t not in seen:
                seen.add(t)
                # "-" for no playbook: an empty field would collapse in affected.sh's `read`
                print(f"{name}\t{pb or '-'}\t{t}")


main()
