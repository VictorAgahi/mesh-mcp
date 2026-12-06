#!/usr/bin/env python3
"""make symbols: look a symbol up with OUR smart_search (decapitated signatures, original line numbers)
instead of reading a 4k-line file. Starts `mesh-mcp run --standalone` with an isolated HOME and audit DB, a
config generated in a temp dir (roots = the current worktree), asks one question, prints the answer, exits.

Binary: $MESH_DEV_DIR/dev-tools/mesh-mcp (override with MESH_DEV_BIN). Refresh it with
`make tools-refresh` from a worktree that is on a fresh p9/base (release build, then copy).

Limits: the session's MCP `smart_search` indexes the MAIN checkout (8.0.1) and cannot see 9.0 code; this
script indexes YOUR worktree. The Rust parser is weaker than the others: a file with a line over 1 KB is
not indexed, so fall back to rg / Read for those.
usage: smart_search.py QUERY [--scope PATH] [--body] [--limit N] [--root DIR]
"""
import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "golden"))
from score_events import McpSession, ScorerError, isolated_env  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("query")
    ap.add_argument("--scope")
    ap.add_argument("--body", action="store_true", help="expand function bodies (include_body)")
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--root", help="workspace root to index (default: the git worktree of the cwd)")
    a = ap.parse_args()
    binary = Path(os.environ.get("MESH_DEV_BIN", Path(os.environ.get("MESH_DEV_DIR", Path.home() / ".cache/mesh-mcp-dev")) / "dev-tools/mesh-mcp"))
    if not binary.is_file():
        sys.exit(f"symbols: no tool binary at {binary}; build it: make tools-refresh")
    root = Path(a.root or subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()).resolve()
    home = Path(tempfile.mkdtemp(prefix="sym-"))
    try:
        cfg = home / "mesh-mcp.toml"
        cfg.write_text(f'[workspace]\nname = "symbols"\nversion = "1.0.0"\nroots = ["{root / "crates"}"]\n'
                       'exclude_patterns = ["**/target/**", "**/node_modules/**"]\n\n[engines.contracts]\nenabled = true\n')
        session = McpSession(binary, cfg, root, isolated_env(home))
        try:
            args = {"query": a.query, "include_body": a.body, "limit": a.limit}
            if a.scope:
                args["scope"] = a.scope
            for _ in range(20):  # the index is built in the background right after start
                out = session.call("smart_search", args)
                if "indexing" not in out[:200].lower():
                    break
                time.sleep(1)
            print(out)
        finally:
            session.close()
    except ScorerError as e:
        sys.exit(f"symbols: {e}")
    finally:
        shutil.rmtree(home, ignore_errors=True)


if __name__ == "__main__":
    main()
