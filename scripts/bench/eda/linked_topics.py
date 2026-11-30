#!/usr/bin/env python3
"""Per-topic view of a comparator run: how many topics with a literal name does the truth contain, how many of them have both a
producer and a consumer ("linked"), and how many of those does mesh-mcp report with both ends.

Names are compared case-insensitively. Topics whose name is not a literal at the call site (null in the truth) are not counted:
they cannot be joined by name. In-process buses count like any other topic (see docs/eda-known-limits.md, L06 and L11).

usage: linked_topics.py <results-label> [--json]      (reads results/<label>/*.json and truth/*.json next to this file)
"""
import collections
import glob
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def norm(n):
    return str(n).casefold() if n else None


def main():
    label = sys.argv[1]
    rows, tot = [], collections.Counter()
    for f in sorted(glob.glob(str(HERE / "truth" / "*.json"))):
        truth = json.load(open(f))
        rf = HERE / "results" / label / (truth["name"] + ".json")
        if not rf.is_file():
            continue
        roles = collections.defaultdict(set)
        for s in truth["sites"]:
            if s[5] or s[2] not in ("producer", "consumer") or not s[4]:
                continue
            roles[(s[3], norm(s[4]))].add(s[2])
        linked = {k for k, v in roles.items() if len(v) == 2}
        mesh = collections.defaultdict(set)
        for s in json.load(open(rf))["sites"]:
            if s[3]:
                mesh[norm(s[3])].add(s[2])
        seen = sum(1 for (_, n) in roles if n in mesh)
        both = sum(1 for (_, n) in linked if mesh.get(n, set()) >= {"producer", "consumer"})
        rows.append((truth["name"], len(roles), len(linked), seen, both))
        tot.update(topics=len(roles), linked=len(linked), seen=seen, both=both)
    print(f"{'repo':34} {'topics':>6} {'linked':>6} {'seen':>5} {'linked-by-mesh':>14}")
    for r in rows:
        print(f"{r[0]:34} {r[1]:6} {r[2]:6} {r[3]:5} {r[4]:14}")
    print(f"{'TOTAL':34} {tot['topics']:6} {tot['linked']:6} {tot['seen']:5} {tot['both']:14}")


if __name__ == "__main__":
    main()
