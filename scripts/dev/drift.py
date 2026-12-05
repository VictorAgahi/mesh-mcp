#!/usr/bin/env python3
"""Fail when docs, skills or agent roles disagree with the code.

Checks: tool counts, cited repository paths, `make` targets, the limits CLAUDE.md states, playbook size.
usage: drift.py [repo root]
"""
import re
import subprocess
import sys
from pathlib import Path

WORDS = ["five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve"]
# Dated records: they describe the past and are allowed to disagree with today's code.
HISTORY = ("CHANGELOG.md", "changelog.d/", "docs/quality.md", "docs/baselines/", "scripts/")
LIVE = ("CLAUDE.md", "AGENT.md", "README.md", "SETUP.md", "docs/", ".agents/", ".claude/")
TOP = r"(?:crates|docs|scripts|examples|tests|\.agents|\.claude|\.github)/"
# (constant, file, phrase CLAUDE.md must hold, value that phrase states)
LIMITS = [
    ("MAX_FILE_SIZE_BYTES", "guard.rs", "384 KB", 384 * 1024),
    ("MAX_NESTING_DEPTH", "guard.rs", "depth <= 64", 64),
    ("QUERY_MATCH_LIMIT", "guard.rs", "match limit 500", 500),
    ("MAX_QUERY_STEPS", "guard.rs", "10,000 steps", 10_000),
    ("MAX_OUTPUT_BYTES", "markdown.rs", "48 KB", 48 * 1024),
]
PLAYBOOK_MAX_LINES = 60
# Paths of a user's project, shown as examples in the setup guides.
EXAMPLES = {".agents/services", ".agents/skills/proto-contract-evolution.md", ".agents/skills/mesh-mcp/SKILL.md", ".agents/mesh-coverage.md"}


def wrong_counts(text, count):
    found = re.findall(r"\b(" + "|".join(WORDS) + r"|\d{1,2}) (?:MCP )?tools\b", text, re.I)
    return [n for n in found if (WORDS.index(n.lower()) + 5 if n.lower() in WORDS else int(n)) not in (count,) and
            (n.lower() in WORDS or int(n) >= 5)]


def cited_paths(text):
    """Backticked repository paths; globs and placeholders are not claims about one file."""
    return [p for p in re.findall(r"`(" + TOP + r"[^`\s:]*)(?::\d+)?`", text) if not re.search(r"[*<>{}$]|NN|\.\.\.", p)]


def links(text):
    prose = re.sub(r"```.*?```|`[^`\n]*`", "", text, flags=re.S)
    return [t.split("#")[0] for t in re.findall(r"\]\(([^)\s]+)\)", prose) if not re.match(r"[a-z]+:|#", t)]


def selftest():
    assert wrong_counts("six tools, 10 MCP tools, ten tools, two tools", 10) == ["six"]
    assert cited_paths("`docs/a.md:12` `crates/*/x.rs` `scripts/b.py`") == ["docs/a.md", "scripts/b.py"]
    assert links("[a](x.md#s) [b](https://e) [c](#d) `[e](f)`") == ["x.md"]


def main(root):
    selftest()
    files = subprocess.run(["git", "-C", str(root), "ls-files"], capture_output=True, text=True, check=True).stdout.split("\n")
    read = lambda f: (root / f).read_text(encoding="utf-8")
    names = set()
    for f in files:
        if f.startswith("crates/mesh-server/src/tools/") and f.endswith(".rs"):
            names.update(n for n in re.findall(r"const NAME: &'static str = \"(\w+)\"", read(f)) if not n.startswith("test_"))
    assert names, "no MCP tool found in crates/mesh-server/src/tools"
    targets = set(re.findall(r"^([a-z][\w-]*):", read("Makefile"), re.M))

    errors = []
    for f in files:
        if not f.endswith(".md") or not f.startswith(LIVE) or f.startswith(HISTORY):
            continue
        text = read(f)
        errors += [f"{f}: says '{n} tools', the server has {len(names)}" for n in wrong_counts(text, len(names))]
        errors += [f"{f}: cites missing path {p}" for p in cited_paths(text) if p not in EXAMPLES and not (root / p).exists()]
        errors += [f"{f}: broken link {t}" for t in links(text) if not ((root / f).parent / t).exists()]
        errors += [f"{f}: unknown target 'make {t}'" for t in re.findall(r"`make (?:-C \S+ )?([a-z][\w-]*)", text) if t not in targets]
        if f.startswith("docs/dev/areas/") and len(text.splitlines()) > PLAYBOOK_MAX_LINES:
            errors.append(f"{f}: over {PLAYBOOK_MAX_LINES} lines, remove an entry before adding one")
    claude = read("CLAUDE.md")
    for const, source, phrase, value in LIMITS:
        path = next(f for f in files if f.startswith("crates/mesh-parsers/src/") and f.endswith("/" + source))
        m = re.search(rf"const {const}: \w+ = ([\d_ *]+);", read(path))
        actual = eval(m[1], {"__builtins__": {}}) if m else None  # digits, underscores and * only
        if actual != value or phrase not in claude:
            errors.append(f"CLAUDE.md: limit '{phrase}' does not match {const} = {actual} in {path}")

    print("\n".join(sorted(errors)) or f"no drift ({len(names)} tools)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).resolve().parents[2]).resolve()))
