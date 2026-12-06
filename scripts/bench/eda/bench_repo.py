#!/usr/bin/env python3
"""One entry point to add or re-check a corpus repository:
sparse clone at the pinned SHA -> cold truth scan -> precision sample -> unmatched clusters -> notes skeleton
-> mesh-mcp comparison (with --binary).

The repository comes from corpus.json: name, url (github https), sha, kind, optional alias, optional sparse
(list of directories), split ("dev" or "held-out"). A held-out repository is validated (is the truth right?) but
never read to fix mesh-mcp. Cloned code is untrusted data: nothing in it is run or built.

usage: bench_repo.py NAME [NAME ...] [--binary BIN --label RUN] [--root $BENCH_REPOS_EDA] [--keep-truth]
"""
import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
URL = re.compile(r"^https://github\.com/[\w.\-]+/[\w.\-]+$")
SHA = re.compile(r"^[0-9a-f]{40}$")
NAME = re.compile(r"^(?!\.)[\w.\-]+$")
SPARSE = re.compile(r"^(?![-/])[\w.\-/]+$")
# no hooks, no links (a link could point outside the clone), no submodules, no LFS downloads, no prompts
SAFE_GIT = ["-c", "core.hooksPath=/dev/null", "-c", "core.symlinks=false", "-c", "submodule.recurse=false",
            "-c", "protocol.allow=never", "-c", "protocol.https.allow=always"]


def check_entry(e):
    """Reject a corpus row that could make git or the file system do something else than a clone."""
    bad = [k for k, rx in (("name", NAME), ("url", URL), ("sha", SHA)) if not rx.match(e.get(k, ""))]
    bad += ["sparse" for p in e.get("sparse", []) if not SPARSE.match(p) or ".." in p.split("/")]
    if e.get("alias") is not None and not NAME.match(e["alias"]):
        bad.append("alias")
    if e.get("split") not in (None, "dev", "held-out"):
        bad.append("split")
    if bad:
        raise ValueError(f"corpus row {e.get('name')!r}: invalid {', '.join(sorted(set(bad)))}")


def git(dest, *args):
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0", GIT_LFS_SKIP_SMUDGE="1")
    subprocess.run(["git", *SAFE_GIT, "-C", str(dest), *args], check=True, env=env, capture_output=True, text=True)


def clone(entry, root):
    dest = Path(root) / entry["name"]
    if (dest / ".git").is_dir():
        head = subprocess.run(["git", "-C", str(dest), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        if head == entry["sha"]:
            return dest, "present"
        raise RuntimeError(f"{dest} is at {head[:10]}, corpus pins {entry['sha'][:10]}: not touching it")
    dest.mkdir(parents=True)
    git(dest, "init", "-q")
    git(dest, "remote", "add", "origin", entry["url"])
    if entry.get("sparse"):
        git(dest, "sparse-checkout", "set", "--cone", *entry["sparse"])
    git(dest, "fetch", "-q", "--depth", "1", "--filter=blob:none", "--no-tags", "origin", entry["sha"])
    git(dest, "checkout", "-q", "--detach", entry["sha"])
    return dest, "cloned"


def notes_skeleton(label, entry, truth):
    rows = "\n".join(f"| {k.replace('|', ' / ')} | {v} |" for k, v in truth["totals"].items()) or "| (no site) | 0 |"
    tree = truth["tree"]
    return f"""# {label} ({entry['url']} @ {entry['sha'][:7]}) -- {entry.get('split', 'dev')}

Kind: {entry.get('kind', 'eda')}. Sparse: {', '.join(entry.get('sparse', [])) or 'whole repository'}.

## Numbers (generated, truth scanner {truth['scanner_patterns']})
| broker / role / prod or test | sites |
| :-- | --: |
{rows}

Dynamic production sites (name not literal): {truth['dynamic_sites_prod']}. Max file depth {tree['max_file_depth']}, files deeper than 10: {tree['files_deeper_than_10']}.

## Precision (from the sample)
NOT JUDGED YET.

## Recall holes (from the unmatched clusters)
NOT JUDGED YET.

## Anchors
"""


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("names", nargs="+")
    ap.add_argument("--root", default=os.environ.get("BENCH_REPOS_EDA", os.path.expanduser("~/.cache/mesh-bench/eda")))
    ap.add_argument("--corpus", default=str(HERE / "corpus.json"))
    ap.add_argument("--binary", help="mesh-mcp binary to compare against the truth")
    ap.add_argument("--label", default="candidate", help="results/<label>/ for the comparison")
    ap.add_argument("--keep-truth", action="store_true", help="do not rescan: keep the frozen truth/ file")
    a = ap.parse_args()
    rows = {e.get("alias", e["name"]): e for e in json.load(open(a.corpus))["repos"]}
    unknown = [n for n in a.names if n not in rows]
    if unknown:
        sys.exit(f"not in {a.corpus}: {', '.join(unknown)}")
    py = [sys.executable]
    common = ["--root", a.root]
    for label in a.names:
        entry = rows[label]
        check_entry(entry)
        dest, how = clone(entry, a.root)
        print(f"== {label}: {how} {dest}", flush=True)
        if not (a.keep_truth and (HERE / "truth" / f"{label}.json").is_file()):
            subprocess.run(py + [str(HERE / "scan_truth.py"), a.corpus, label, *common], check=True)
        for script in ("sample.py", "unmatched.py"):
            subprocess.run(py + [str(HERE / script), label, "--dir", entry["name"], *common], check=True)
        notes = HERE / "notes" / f"{label}.md"
        if not notes.exists():
            truth = json.load(open(HERE / "truth" / f"{label}.json"))
            notes.write_text(notes_skeleton(label, entry, truth))
            print(f"{notes}: skeleton written")
    if a.binary:
        subprocess.run(py + [str(HERE / "compare.py"), "--binary", a.binary, "--label", a.label, "--corpus", a.corpus,
                             *common, *a.names], check=True)


if __name__ == "__main__":
    main()
