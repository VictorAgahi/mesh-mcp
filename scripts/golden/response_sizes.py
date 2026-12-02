#!/usr/bin/env python3
"""trace_flow response size, in bytes, for every golden chain (all pages joined).

usage: response_sizes.py <mesh-mcp binary>
"""
import shutil
import sys
import tempfile
from pathlib import Path

import score_events as se


def main(binary):
    binary = Path(binary).resolve()
    sizes = {}
    for path in sorted((se.REPO_ROOT / "tests/golden/events").glob("*.expected.yaml")):
        golden = se.load_golden(path)
        if not golden["chains"]:
            continue
        root, config = se.resolve_corpus_paths(golden)
        home = Path(tempfile.mkdtemp(prefix="rs-"))
        try:
            env = se.isolated_env(home)
            session = se.McpSession(binary, se.corpus_config(golden, root, home, config), root, env)
            try:
                for ch in golden["chains"]:
                    sizes[f"{golden['corpus']}/{ch['id']}"] = len(se.trace_chain(session, "trace_flow", ch, False).encode())
            finally:
                session.close()
        finally:
            shutil.rmtree(home, ignore_errors=True)
    assert sizes, "no golden chain measured"
    ordered = sorted(sizes.values())
    for key, n in sizes.items():
        print(f"{n:7} {key}")
    print(f"chains={len(ordered)} total={sum(ordered)} median={ordered[len(ordered) // 2]} max={ordered[-1]}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
