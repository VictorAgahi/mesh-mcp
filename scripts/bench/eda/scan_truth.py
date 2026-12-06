#!/usr/bin/env python3
"""Cold ground-truth scan of event-driven call sites in a checked-out repository.

Independent of mesh-mcp on purpose: it reads source text with regexes and never calls the indexer, so a
difference between this file and a mesh-mcp run is attributable to one of them. The patterns are a table
(PATTERNS below), one row per library idiom, so a miss can be traced to the row that should have matched.

Output (`truth/<name>.json`) is deterministic: same checkout, same bytes. It records:
  - every site: file, line, role (producer|consumer|binding), broker, name (literal or null), test flag, pattern id
  - totals per (broker, role, test) and the distinct literal names
  - tree facts (files per language, max file depth, files deeper than the crawler's default of 10)
Dynamic names (a variable, a template string, a constant) are stored as null, never guessed.

usage: scan_truth.py <corpus.json> [repo-name ...] [--root DIR] [--out DIR]
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys

SCHEMA = 1
SKIP_DIRS = {".git", "node_modules", "vendor", "build", "target", "dist", "out", "bin", "obj", ".gradle",
             ".idea", "__pycache__", ".venv", "venv", "site-packages", ".agents", ".next", ".nx"}
TEST_DIRS = {"test", "tests", "__tests__", "spec", "specs", "e2e", "testing", "fixtures", "testdata",
             "integration-test", "component-test", "contracttest", "integrationtest", "componenttest",
             "attic", "mocks", "__mocks__", "testutils", "test-utils", "end-to-end-tests"}
EXT_LANG = {".java": "java", ".kt": "kotlin", ".cs": "csharp", ".go": "go", ".py": "python", ".ts": "ts",
            ".tsx": "ts", ".js": "js", ".mjs": "js", ".yml": "yaml", ".yaml": "yaml", ".properties": "props",
            ".rb": "ruby", ".rs": "rust", ".php": "php", ".scala": "scala", ".proto": "proto"}
MAX_FILE = 1_000_000
MAX_LINE = 2000
WINDOW = 4  # a call's name may sit on one of the next lines

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from patterns_base import P, LIT, CODE  # noqa: E402
import patterns_java, patterns_csgo, patterns_tspy  # noqa: E402

PATTERNS = patterns_java.PATTERNS + patterns_csgo.PATTERNS + patterns_tspy.PATTERNS


def is_test(rel):
    parts = [p.lower() for p in rel.split("/")]
    # A package folder named like a test dir (Kotlin kafka/e2e/) under src/main is production code.
    # .NET test projects are folders named `X.Tests`, `X.Integration.Tests`, `X.UnitTests`.
    if "src/main" not in rel and any(p in TEST_DIRS or p.endswith((".tests", ".test", "tests.unit", "unittests", "integrationtests")) for p in parts[:-1]):
        return True
    n = parts[-1]
    stem = n.split(".")[0]
    return (".test." in n or ".spec." in n or stem.endswith(("test", "tests", "_test", "it", "spec"))
            and stem != "it") or stem.startswith("test_")


VENDORED = re.compile(r"(\.min\.js$|/(angular|jquery|bootstrap|lodash|moment)[\w.\-]*\.js$)", re.I)


def is_vendored(rel):
    """Minified or well-known vendored JS libraries: not project code, never a source of event sites."""
    return bool(VENDORED.search("/" + rel))


COMMENT_PREFIX = {"python": ("#",), "ruby": ("#",), "yaml": ("#",), "props": ("#",)}


def is_comment(lang, line):
    """A line that is only a comment: a commented-out call is not a site. Trailing comments stay."""
    # "* " is the body of a block comment (javadoc): no call starts that way
    return line.lstrip().startswith(COMMENT_PREFIX.get(lang, ("//", "/*", "* ")))


def walk(root):
    for d, dirs, files in os.walk(root):
        dirs[:] = sorted(x for x in dirs if x not in SKIP_DIRS and not x.startswith(".git"))
        for f in sorted(files):
            yield os.path.join(d, f)


def first_literal(m):
    for g in m.groups():
        if g:
            return g
    return None


def scan_file(path, rel, lang, plist, out):
    try:
        if os.path.getsize(path) > MAX_FILE:
            return
        text = open(path, encoding="utf-8", errors="replace").read()
    except OSError:
        return
    lines = text.split("\n")
    test = is_test(rel)
    for p in plist:
        if p["requires"] and not any(r in text for r in p["requires"]):
            continue
        for i, line in enumerate(lines):
            if len(line) > MAX_LINE or is_comment(lang, line):
                continue
            m = p["call"].search(line)
            if not m:
                continue
            name = None
            if p["name"] is None:
                name = first_literal(m)
            else:
                window = "\n".join(lines[i:i + WINDOW])
                nm = p["name"].search(window[m.start():])
                if nm:
                    name = first_literal(nm)
            out.append([rel, i + 1, p["role"], p["broker"], name, test, p["id"]])


def scan_repo(root):
    sites, langs, max_depth, deep = [], {}, 0, 0
    by_lang = {}
    for p in PATTERNS:
        for lg in p["langs"]:
            by_lang.setdefault(lg, []).append(p)
    for path in walk(root):
        rel = os.path.relpath(path, root).replace(os.sep, "/")
        ext = os.path.splitext(path)[1].lower()
        lang = EXT_LANG.get(ext)
        if lang is None or is_vendored(rel) or os.path.islink(path):  # untrusted clone
            continue
        depth = rel.count("/") + 1  # directories below the root + the file itself
        langs[lang] = langs.get(lang, 0) + 1
        max_depth = max(max_depth, depth)
        if depth > 10:
            deep += 1
        if lang in by_lang:
            scan_file(path, rel, lang, by_lang[lang], sites)
    sites.sort(key=lambda s: (s[0], s[1], s[6], s[4] or ""))
    return sites, langs, max_depth, deep


def summarize(sites):
    tot = {}
    names = {}
    for rel, line, role, broker, name, test, pid in sites:
        key = f"{broker}|{role}|{'test' if test else 'prod'}"
        tot[key] = tot.get(key, 0) + 1
        if name and not test:
            names.setdefault(broker, set()).add(name)
    dyn = sum(1 for s in sites if s[4] is None and not s[5] and s[2] != "binding")
    return dict(sorted(tot.items())), {k: sorted(v) for k, v in sorted(names.items())}, dyn


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("corpus")
    ap.add_argument("names", nargs="*")
    ap.add_argument("--root", default=os.environ.get("BENCH_REPOS_EDA", os.path.expanduser("~/.cache/mesh-bench/eda")))
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "truth"))
    a = ap.parse_args()
    corpus = json.load(open(a.corpus))
    os.makedirs(a.out, exist_ok=True)
    for entry in corpus["repos"]:
        if a.names and entry["name"] not in a.names and entry.get("alias") not in a.names:
            continue
        root = os.path.join(a.root, entry["name"])
        if not os.path.isdir(root):
            print(f"skip {entry['name']}: not cloned", file=sys.stderr)
            continue
        head = subprocess.run(["git", "-C", root, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        if entry.get("sha") and head != entry["sha"]:
            print(f"WARN {entry['name']}: checkout {head[:10]} != pinned {entry['sha'][:10]}", file=sys.stderr)
        sites, langs, max_depth, deep = scan_repo(root)
        totals, names, dyn = summarize(sites)
        label = entry.get("alias", entry["name"])
        doc = dict(schema=SCHEMA, name=label, url=entry["url"], sha=head, kind=entry["kind"],
                   scanner_patterns=hashlib.sha256("\n".join(p["id"] + p["call"].pattern for p in PATTERNS).encode()).hexdigest()[:12],
                   tree=dict(files_by_language=dict(sorted(langs.items())), max_file_depth=max_depth,
                             files_deeper_than_10=deep),
                   totals=totals, distinct_literal_names=names, dynamic_sites_prod=dyn,
                   notes="notes/" + label + ".md", sites=sites)
        path = os.path.join(a.out, label + ".json")
        with open(path, "w") as f:
            json.dump(doc, f, indent=0, sort_keys=True, separators=(",", ":"))
            f.write("\n")
        prod = sum(v for k, v in totals.items() if k.endswith("|prod") and not k.split("|")[1] == "binding")
        print(f"{label:34} sites={len(sites):5} prod(p+c)={prod:5} dyn={dyn:4} deeper10={deep:4} maxdepth={max_depth}")


if __name__ == "__main__":
    main()
