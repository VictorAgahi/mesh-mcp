#!/usr/bin/env python3
"""Draw production truth sites with their context, to judge the precision of the cold scan by hand.

Writes one markdown file: for each sampled site, the pattern row that matched and CONTEXT lines around it, with an
empty `verdict:` line (yes / no + reason). The draw is deterministic (same truth file, same sites).

usage: sample.py LABEL [--n 25] [--root $BENCH_REPOS_EDA] [--dir CLONE_DIR_NAME] [--out FILE]
"""
import argparse
import hashlib
import json
import os
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONTEXT = 3
MAX_SHOWN = 200  # characters of one source line


def pick(sites, n):
    """n production producer/consumer sites, ordered by a hash of the row so the draw is stable and spread out."""
    prod = [s for s in sites if not s[5] and s[2] in ("producer", "consumer")]
    key = lambda s: hashlib.sha256(f"{s[0]}:{s[1]}:{s[6]}".encode()).hexdigest()
    return sorted(sorted(prod, key=key)[:n], key=lambda s: (s[0], s[1], s[6])), len(prod)


def read_lines(root, rel):
    path = os.path.join(root, rel)
    real, base = os.path.realpath(path), os.path.realpath(root)
    # a cloned repository is untrusted: never follow a link out of it
    if os.path.islink(path) or not real.startswith(base + os.sep):
        return []
    with open(real, encoding="utf-8", errors="replace") as f:
        return f.read().split("\n")


def render(label, root, sites, total):
    out = [f"# Precision sample: {label}", "", f"{len(sites)} of {total} production sites. Judge each: `yes` if the marked line is a",
           "real producer/consumer of that broker (and the name, when shown, is its destination), else `no` + reason.", ""]
    for i, (rel, line, role, broker, name, _test, pid) in enumerate(sites, 1):
        lines = read_lines(root, rel)
        lo, hi = max(1, line - CONTEXT), min(len(lines), line + CONTEXT)
        out += [f"## {i}. {role} {broker} `{name if name else '(dynamic)'}`", "", f"`{rel}:{line}` (pattern `{pid}`)", "", "~~~text"]
        out += [f"{'>' if n == line else ' '}{n:5} {lines[n - 1][:MAX_SHOWN]}" for n in range(lo, hi + 1)]
        out += ["~~~", "", "verdict:", ""]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("label")
    ap.add_argument("--n", type=int, default=25)
    ap.add_argument("--root", default=os.environ.get("BENCH_REPOS_EDA", os.path.expanduser("~/.cache/mesh-bench/eda")))
    ap.add_argument("--dir", help="clone directory name when it differs from the label")
    ap.add_argument("--out")
    a = ap.parse_args()
    truth = json.load(open(HERE / "truth" / f"{a.label}.json"))
    sites, total = pick(truth["sites"], a.n)
    text = render(a.label, os.path.join(a.root, a.dir or a.label), sites, total)
    out = Path(a.out) if a.out else HERE / "work" / f"{a.label}.sample.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text + "\n")
    print(f"{out}: {len(sites)}/{total} sites")


if __name__ == "__main__":
    main()
