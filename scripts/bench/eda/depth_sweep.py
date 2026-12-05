#!/usr/bin/env python3
"""Crawl-depth sweep: for each repo and each depth, run `mesh-mcp graph --format json` and record files scanned, nodes,
Produces/Consumes edges, wall time and peak RSS (macOS `/usr/bin/time -l`). The binary must read the depth from the
environment variable MESH_CRAWL_MAX_DEPTH (a measurement build) or from the config key given with --config-key.

usage: depth_sweep.py --binary BIN --depths 10,24,100 [--timeout 900] [--out depth.json] name=/abs/path ...
"""
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "golden"))
import score_events as se  # noqa: E402


def one(binary, repo, depth, timeout, config_key):
    home = Path(tempfile.mkdtemp(prefix="depth-"))
    cfg = home / "mesh-mcp.toml"
    extra = f"{config_key} = {depth}\n" if config_key else ""
    cfg.write_text(f'[workspace]\nname = "w"\nversion = "1.0.0"\n{extra}roots = ["{repo}"]\n\n[engines.contracts]\nenabled = true\n\n[engines.docs]\nenabled = false\n')
    env = se.isolated_env(home)
    env["MESH_CRAWL_MAX_DEPTH"] = str(depth)
    out = home / "g.json"
    t0 = time.monotonic()
    try:
        p = subprocess.run(["/usr/bin/time", "-l", binary, "--config", str(cfg), "graph", "--format", "json", "-o", str(out)],
                           env=env, cwd=repo, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return dict(depth=depth, error="timeout")
    wall = time.monotonic() - t0
    err = p.stderr
    m = re.search(r"(\d+)\s+maximum resident set size", err)
    f = re.search(r"Workspace scan complete: (\d+) files", err)
    res = dict(depth=depth, wall_s=round(wall, 1), rss_mb=round(int(m.group(1)) / 1048576) if m else None,
               files=int(f.group(1)) if f else None)
    try:
        g = json.load(open(out))
        kinds = {}
        for e in g["edges"]:
            kinds[e["kind"]] = kinds.get(e["kind"], 0) + 1
        res.update(nodes=g["total_nodes"], edges=g["total_edges"], produces=kinds.get("Produces", 0),
                   consumes=kinds.get("Consumes", 0))
    except Exception as ex:
        res["error"] = str(ex)[:80]
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--depths", default="10,24,100")
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--config-key", help="workspace config key carrying the depth (default: env var only)")
    ap.add_argument("--out")
    ap.add_argument("repos", nargs="+", help="name=/abs/path")
    a = ap.parse_args()
    rows = {}
    print(f"{'repo':32} {'depth':>5} {'files':>7} {'nodes':>7} {'prod':>5} {'cons':>5} {'wall_s':>7} {'rss_mb':>7}")
    for spec in a.repos:
        name, path = spec.split("=", 1)
        rows[name] = []
        for d in [int(x) for x in a.depths.split(",")]:
            r = one(a.binary, path, d, a.timeout, a.config_key)
            rows[name].append(r)
            print(f"{name:32} {d:5} {r.get('files') or 0:7} {r.get('nodes') or 0:7} {r.get('produces') or 0:5} "
                  f"{r.get('consumes') or 0:5} {r.get('wall_s') or 0:7} {r.get('rss_mb') or 0:7} {r.get('error', '')}")
    if a.out:
        json.dump(rows, open(a.out, "w"), indent=1, sort_keys=True)


if __name__ == "__main__":
    main()
