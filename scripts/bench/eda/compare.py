#!/usr/bin/env python3
"""Run a mesh-mcp binary on the benchmark repos and compare it with the cold ground truth and with an earlier run.

For each repo: `mesh-mcp graph --format json` (isolated HOME, never the user's meshd), keep the Produces / Consumes
edges as sites (file, line, role, topic, confidence), drop test files with the same path rule as scan_truth.py, then
  1. match them with truth/<repo>.json (non-test producer/consumer rows): same file and role, same name when both are
     literals, else the nearest line within LINE_SLACK; one-to-one;
  2. report recall (truth sites found), precision (mesh sites that are real), the lost and extra sites;
  3. save results/<label>/<repo>.json so the next version can be diffed against it (--baseline results/<old-label>).

Recall is measured against a regex scan: a "mesh extra" may be a real site the scan missed (see notes/<repo>.md).

usage: compare.py --binary BIN --label 9.0.0 [--root $BENCH_REPOS_EDA] [--baseline results/<label>]
                  [--config-extra FILE.toml] [--fail-on-loss] [repo ...]
"""
import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "golden"))
import scan_truth  # noqa: E402
import score_events as se  # noqa: E402

LINE_SLACK = 3


def mesh_sites(graph, root):
    nodes = {n["id"]: n for n in graph.get("nodes", [])}
    out = []
    for e in graph.get("edges", []):
        if e["kind"] == "Produces":
            site, role = nodes.get(e["from"]), "producer"
        elif e["kind"] == "Consumes":
            site, role = nodes.get(e["to"]), "consumer"
        else:
            continue
        if not site or se._is_hub(site):
            continue
        rel = os.path.relpath(site["file_path"], root).replace(os.sep, "/")
        if rel.startswith(".."):
            continue
        out.append([rel, site["line_start"], role, e.get("metadata"), e.get("confidence")])
    out.sort(key=lambda s: (s[0], s[1], s[2], s[3] or ""))
    return out


def match(truth, mesh):
    """one-to-one: by (file, role, name) first, then by (file, role, nearest line within LINE_SLACK)"""
    used, pairs = set(), []
    for pass_ in (0, 1):
        for ti, t in enumerate(truth):
            if ti in {p[0] for p in pairs}:
                continue
            best, bd = None, None
            for mi, m in enumerate(mesh):
                if mi in used or m[0] != t[0] or m[2] != t[2]:
                    continue
                d = abs(m[1] - t[1])
                if pass_ == 0:
                    if t[3] and m[3] and t[3].casefold() == str(m[3]).casefold():
                        if bd is None or d < bd:
                            best, bd = mi, d
                elif d <= LINE_SLACK and (bd is None or d < bd):
                    best, bd = mi, d
            if best is not None:
                used.add(best)
                pairs.append((ti, best))
    return pairs, used


def recipe_text(entry, a):
    if not a.recipes:
        return ""
    f = Path(a.recipes) / (entry.get("alias", entry["name"]) + ".toml")
    return "\n" + f.read_text() if f.is_file() else ""


def run_repo(entry, a, extra_cfg):
    extra_cfg = extra_cfg + recipe_text(entry, a)
    name = entry["name"]
    label = entry.get("alias", name)
    root = os.path.join(a.root, name)
    home = Path(tempfile.mkdtemp(prefix="eda-cmp-"))
    cfg = home / "mesh-mcp.toml"
    cfg.write_text(f'[workspace]\nname = "{label}"\nversion = "1.0.0"\nroots = ["{root}"]\n\n[engines.contracts]\nenabled = true\n\n'
                   f"[engines.docs]\nenabled = false\n\n{extra_cfg}\n")
    graph = se.run_graph(a.binary, cfg, Path(root), se.isolated_env(home), home)
    sites = mesh_sites(graph, root)
    prod = [s for s in sites if not scan_truth.is_test(s[0])]
    truth = json.load(open(HERE / "truth" / f"{label}.json"))
    t_sites = [s for s in truth["sites"] if not s[5] and s[2] in ("producer", "consumer")]
    t_rows = [[s[0], s[1], s[2], s[4]] for s in t_sites]
    pairs, used = match(t_rows, prod)
    by_broker = {}
    matched_t = {p[0] for p in pairs}
    for ti, s in enumerate(t_sites):
        b = by_broker.setdefault(s[3], [0, 0])
        b[1] += 1
        b[0] += ti in matched_t
    res = dict(by_broker=by_broker, label=label, sites=prod, topics=sorted({s[3] for s in prod if s[3]}),
               truth_prod=len(t_rows), mesh_prod=len(prod), matched=len(pairs),
               recall=None if not t_rows else round(len(pairs) / len(t_rows), 3),
               precision=None if not prod else round(len(used) / len(prod), 3),
               lost=[t_sites[ti][:5] for ti in range(len(t_rows)) if ti not in {p[0] for p in pairs}],
               extra=[prod[mi] for mi in range(len(prod)) if mi not in used])
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--root", default=os.environ.get("BENCH_REPOS_EDA", os.path.expanduser("~/.cache/mesh-bench/eda")))
    ap.add_argument("--corpus", default=str(HERE / "corpus.json"))
    ap.add_argument("--baseline")
    ap.add_argument("--recipes", help="directory of per-repo recipes (<label>.toml, regex patterns / declared calls) appended to the config of that repo")
    ap.add_argument("--config-extra", help="TOML file appended to every generated config (e.g. a crawl depth key)")
    ap.add_argument("--fail-on-loss", action="store_true", help="exit 1 when a site found by the baseline is now missing")
    ap.add_argument("names", nargs="*")
    a = ap.parse_args()
    extra = Path(a.config_extra).read_text() if a.config_extra else ""
    out_dir = HERE / "results" / a.label
    out_dir.mkdir(parents=True, exist_ok=True)
    lost_vs_base = 0
    agg = {}
    print(f"{'repo':34} {'truth':>6} {'mesh':>6} {'match':>6} {'recall':>7} {'prec':>6}  vs-baseline(lost/new)")
    for entry in json.load(open(a.corpus))["repos"]:
        if a.names and entry["name"] not in a.names and entry.get("alias") not in a.names:
            continue
        if not os.path.isdir(os.path.join(a.root, entry["name"])):
            continue
        try:
            r = run_repo(entry, a, extra)
        except Exception as ex:  # one broken repo must not hide the others
            print(f"{entry['name']:34} ERROR {str(ex)[:80]}")
            continue
        base = ""
        if a.baseline:
            bp = Path(a.baseline) / f"{r['label']}.json"
            if not bp.is_file():
                bp = HERE / a.baseline / f"{r['label']}.json"
            if bp.is_file():
                old = {tuple(s[:3]) for s in json.load(open(bp))["sites"]}
                new = {tuple(s[:3]) for s in r["sites"]}
                r["lost_vs_baseline"] = sorted(old - new)
                r["new_vs_baseline"] = sorted(new - old)
                lost_vs_base += len(old - new)
                base = f"{len(old - new)}/{len(new - old)}"
        for b, (m, n) in r["by_broker"].items():
            x = agg.setdefault(b, [0, 0])
            x[0] += m
            x[1] += n
        json.dump(r, open(out_dir / f"{r['label']}.json", "w"), indent=0, sort_keys=True, separators=(",", ":"))
        fmt = lambda v: "   n/a" if v is None else f"{v:6.3f}"
        print(f"{r['label']:34} {r['truth_prod']:6} {r['mesh_prod']:6} {r['matched']:6} {fmt(r['recall']):>7} {fmt(r['precision']):>6}  {base}")
    print("\nrecall by truth broker (matched/truth, all repos):")
    for b, (m, n) in sorted(agg.items(), key=lambda kv: -kv[1][1]):
        print(f"  {b:14} {m:4}/{n:<4} {m / n:6.1%}")
    if a.fail_on_loss and lost_vs_base:
        sys.exit(1)


if __name__ == "__main__":
    main()
