#!/usr/bin/env python3
"""Pre-warm the mesh index of the tasks-k8s workspace and time it (feasibility step; timing only, no output is read).

    /usr/bin/time -l python3 -I warm.py --binary PATH/mesh-mcp --workspace WS --home WARM_HOME [--again]

Starts `run --standalone` with HOME=WARM_HOME (isolated audit DB and a short socket path, never the user's meshd), sends
initialize, then one `find_dependents` call, which answers only once the index is built, and prints the wall time of that
call. The reply text is discarded (only its length and the isError flag are kept). The index cache the run leaves in
WARM_HOME/.cache/mesh-mcp is what `run.py --warm-home WARM_HOME` copies into every T run. `--again` repeats the
start-up on the same HOME to time a warm start. The peak RSS is the `maximum resident set size` of `/usr/bin/time -l`
(the largest process of the tree, the server).
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "golden"))
import score_events as se  # noqa: E402


def once(binary, cfg, root, home):
    env = se.isolated_env(home)
    env["MESH_SOCKET_PATH"] = str(Path(home) / "m.sock")  # keep it short: AF_UNIX paths are limited to about 100 bytes
    t0 = time.monotonic()
    s = se.McpSession(binary, cfg, root, env)
    t_init = time.monotonic() - t0
    res = s.rpc("tools/call", {"name": "find_dependents", "arguments": {"target": "k8s.io/apimachinery/pkg/util/wait"}})
    dt = time.monotonic() - t0
    s.close()
    return {"init_s": round(t_init, 2), "first_call_s": round(dt, 2), "is_error": bool(res.get("isError")),
            "reply_chars": sum(len(c.get("text", "")) for c in res.get("content", []))}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True, type=Path)
    ap.add_argument("--workspace", required=True, type=Path)
    ap.add_argument("--home", required=True, type=Path)
    ap.add_argument("--again", action="store_true")
    a = ap.parse_args()
    se.CALL_TIMEOUT_S = 3600.0
    a.home.mkdir(parents=True, exist_ok=True)
    cfg, root = a.workspace / "cfg" / "k8s.toml", a.workspace / "k8s"
    print(json.dumps({"run": "cold" if not (a.home / ".cache").exists() else "warm", **once(a.binary, cfg, root, a.home)}))
    if a.again:
        print(json.dumps({"run": "warm", **once(a.binary, cfg, root, a.home)}))


if __name__ == "__main__":
    main()
