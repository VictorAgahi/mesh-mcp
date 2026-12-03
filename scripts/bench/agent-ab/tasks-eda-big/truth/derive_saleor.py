#!/usr/bin/env python3
"""First-pass truth of the four saleor tasks (E1-E4), from Python `ast` only (no graph tool, mesh-mcp never used).

    SALEOR_SRC=<pinned saleor checkout> python3 derive_saleor.py [--write DIR]   (DIR = ../expected)

Reverse tasks (E1-E3): `entries.py` is a name-based reverse reachability over the non-test, non-migration source (every def
or class that references a name, then the references to that def, to a fixed point). Seeds are the DIRECT emitters, read from
`refs.py` and checked by hand (DERIVATION.md): the event constant where it is the argument of an emitting call, or the function
that triggers the event. The `WEBHOOK_EVENTS_FOR_*` sets are NOT seeds: they only pre-fetch the webhooks to call, the emission is
the explicit constant in the call. `Meta` references (webhook_events_info) are documentation and are skipped by entries.py.
Forward task (E4): `forward.py` from handle_fully_paid_order, plus the notify registry.
"""
import argparse
import contextlib
import io
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import entries  # noqa: E402
import forward  # noqa: E402

# Entries of the closure that are not entry points of the question (class-body references, queries, dev commands).
NOT_ENTRY_CLASSES = {"Subscription", "WebhookQueries", "OrderQueries"}
# Stripe views: reached only through the plugin manager's dispatch on the plugin id in the URL (manager.webhook ->
# __run_method_on_single_plugin(plugin, "webhook") -> StripeGatewayPlugin.webhook). Excluded from scoring in both directions.
STRIPE_VIEWS = ["view saleor.plugins.views.handle_plugin_per_channel_webhook", "view saleor.plugins.views.handle_plugin_webhook"]

REVERSE = {"E1": ["ORDER_UPDATED"], "E2": ["ORDER_FULLY_PAID"], "E3": ["trigger_product_variant_out_of_stock"]}


def reverse(seeds):
    found, _ = entries.run(seeds, set())
    out = set()
    for e in found:
        kind, name = e.split(" ", 1)
        if kind == "graphql" and name in NOT_ENTRY_CLASSES:
            continue
        if kind == "view" and ".management.commands." in name:
            continue  # management commands are out of the question's scope
        out.add(f"{kind} saleor.{name}" if kind in ("task", "view") else e)
    return sorted(out)


def hops(seeds):
    """{entry: reference edges from the entry's class or function down to the seed} (shortest, over entries.run's edges)."""
    found, edges = entries.run(seeds, set())
    dist = {s: 0 for s in seeds}
    for _ in range(80):  # relax until stable; the closure is a few dozen names deep at most
        changed = False
        for name, q, _loc in edges:
            if name in dist:
                fn = q.split(":", 1)[1].split(".")[-1]
                if dist.get(fn, 1 << 30) > dist[name] + 1:
                    dist[fn] = dist[name] + 1
                    changed = True
        if not changed:
            break
    out = {}
    for name, q, _loc in edges:
        if name in dist:
            cls = q.split(":", 1)[1].split(".")[0]
            for e in (f"graphql {cls}", f"task {q.split(':')[0]}.{q.split(':')[1].split('.')[-1]}"):
                if e in found:
                    out[e] = min(out.get(e, 1 << 30), dist[name] + 1)
    return out


def fanout():
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
        forward.run("order.actions:handle_fully_paid_order", 30, set(), False)
    lines = [l.split("\t") for l in buf.getvalue().splitlines() if "\t" in l]
    # NOTIFY_USER: the deprecated async event WebhookPlugin.notify emits for every manager.notify (ignored, see DERIVATION.md)
    return sorted(f"{k} {v}" for k, v in lines if k in ("EVENT", "NOTIFY", "TASK") and v != "NOTIFY_USER")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", type=Path)
    ap.add_argument("--hops", action="store_true", help="print min/median/max reference edges per reverse task")
    a = ap.parse_args()
    result = {t: reverse(s) for t, s in REVERSE.items()}
    result["E4"] = fanout()
    if a.hops:
        for t, seeds in REVERSE.items():
            d = sorted(hops(seeds).values())
            print(f"{t} hops: n={len(d)} min={d[0]} median={d[len(d) // 2]} max={d[-1]}")
    for t, rows in result.items():
        print(f"{t}: {len(rows)} rows")
        if a.write:
            (a.write / f"{t}.txt").write_text("\n".join(rows) + "\n")
    if a.write:
        for t in ("E1", "E2", "E3"):
            (a.write / f"{t}.ignored.txt").write_text("\n".join(STRIPE_VIEWS) + "\n")
        (a.write / "E4.ignored.txt").write_text("EVENT NOTIFY_USER\n")


if __name__ == "__main__":
    main()
