"""Forward reachability truth helper (static, name-based, branch-insensitive).

python3 forward.py <module:qualname> [maxdepth] [--skip a,b] [--why]
Collects endpoints reachable from the start function:
  EVENT  <WebhookEventAsyncType member>  (constants referenced, module-level event sets resolved,
                                          manager.<hook>(...) resolved through WebhookPlugin.<hook>)
  NOTIFY <NotifyEventType member>        (manager.notify(<const>) or variable-held constants)
  TASK   <celery task function>          (<task>.delay / .apply_async / signature)
Name collisions: a bare or self./cls. call follows every def with that name in the SAME module first,
otherwise every def with that name; '--why' prints the path for each endpoint so it can be checked.
"""
import ast
import os
import sys
from collections import defaultdict

from refs import ROOT, src_files

DEFS = defaultdict(list)       # simple name -> [(mod, qual, node)]
MODSETS = {}                   # (mod, NAME) -> set of event constants for module-level event sets
TASKS = set()
TREES = {}


def load():
    for p in src_files():
        rel = os.path.relpath(p, ROOT)
        mod = rel[:-3].replace("/", ".")
        tree = ast.parse(open(p, encoding="utf-8").read())
        TREES[mod] = tree

        def rec(node, stack):
            for ch in ast.iter_child_nodes(node):
                if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    DEFS[ch.name].append((mod, ".".join(stack + [ch.name]), ch))
                    for d in ch.decorator_list:
                        t = ast.unparse(d)
                        if "app.task" in t or "shared_task" in t:
                            TASKS.add(ch.name)
                    rec(ch, stack + [ch.name])
                elif isinstance(ch, ast.ClassDef):
                    rec(ch, stack + [ch.name])
        rec(tree, [])
        for st in tree.body:
            if isinstance(st, ast.Assign) and len(st.targets) == 1 and isinstance(st.targets[0], ast.Name):
                evs = {n.attr for n in ast.walk(st.value)
                       if isinstance(n, ast.Attribute) and ast.unparse(n.value) == "WebhookEventAsyncType"}
                names = {n.id for n in ast.walk(st.value) if isinstance(n, ast.Name)}
                if evs or names & {k[1] for k in MODSETS}:
                    MODSETS[(mod, st.targets[0].id)] = (evs, names)


def modset(mod, name, seen=None):
    seen = seen or set()
    if (mod, name) not in MODSETS or (mod, name) in seen:
        return set()
    seen.add((mod, name))
    evs, names = MODSETS[(mod, name)]
    out = set(evs)
    for n in names:
        out |= modset(mod, n, seen)
    return out


def webhook_plugin_events(hook):
    out = set()
    for mod, qual, node in DEFS.get(hook, []):
        if mod == "plugins.webhook.plugin" and qual.startswith("WebhookPlugin."):
            for n in ast.walk(node):
                if isinstance(n, ast.Attribute) and ast.unparse(n.value) == "WebhookEventAsyncType":
                    out.add(n.attr)
    return out


def analyze(mod, node):
    """Return (endpoints, callee_names) for one function body (nested defs excluded)."""
    ends, callees = set(), []
    body_nodes = []

    def rec(n):
        for ch in ast.iter_child_nodes(n):
            if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)) and ch is not node:
                if isinstance(ch, ast.Lambda):
                    body_nodes.append(ch)
                    rec(ch)
                else:
                    callees.append(("local", ch.name))  # nested def: assume it runs
                continue
            body_nodes.append(ch)
            rec(ch)
    rec(node)
    callish = set()
    for n in body_nodes:
        if isinstance(n, ast.Call):
            callish.add(id(n.func))
            callish.update(id(a) for a in n.args)
            callish.update(id(k.value) for k in n.keywords)
    # a function stored in a tuple/list literal and called through a loop variable (`for a, trigger, b in [(x, fn, y)]: trigger(...)`)
    # is followed as if called: the name is the only place it appears
    for n in body_nodes:
        if isinstance(n, (ast.Tuple, ast.List)):
            for e in n.elts:
                if isinstance(e, ast.Name):
                    callish.add(id(e))
    for n in body_nodes:
        if isinstance(n, ast.Attribute):
            recv = ast.unparse(n.value)
            if recv == "WebhookEventAsyncType":
                ends.add(("EVENT", n.attr))
            elif recv == "NotifyEventType":
                ends.add(("NOTIFY", n.attr))
            elif "manager" in recv.split(".")[-1] or recv.endswith("plugins_manager"):
                if n.attr != "notify":
                    for ev in webhook_plugin_events(n.attr):
                        ends.add(("EVENT", ev))
                    ends.add(("HOOK", n.attr))
                    callees.append(("WEBHOOK_PLUGIN", n.attr))  # follow WebhookPlugin.<hook> body
            elif n.attr in ("delay", "apply_async", "s", "si", "signature"):
                t = recv.split(".")[-1]
                if t in TASKS:
                    ends.add(("TASK", t))
                    callees.append(("", t))  # follow the enqueued task body
            elif id(n) in callish:
                callees.append((recv, n.attr))
        elif isinstance(n, ast.Name):
            if (mod, n.id) in MODSETS and not n.id.endswith("_MAP"):
                for ev in modset(mod, n.id):
                    ends.add(("EVENT", ev))
            if id(n) in callish:
                callees.append(("", n.id))
    return ends, callees


GENERIC = {"save", "get", "update", "create", "delete", "clean", "validate", "run", "call", "filter",
           "perform_mutation", "mutate", "post_save_action", "success_response", "__init__", "handle",
           "send", "process", "execute", "add", "remove", "set", "items", "values", "first", "all"}


def resolve(mod, recv, name):
    cands = DEFS.get(name, [])
    if not cands:
        return []
    if recv == "WEBHOOK_PLUGIN":
        return [c for c in cands if c[0] == "plugins.webhook.plugin" and c[1].startswith("WebhookPlugin.")]
    same = [c for c in cands if c[0] == mod]
    if recv in ("self", "cls", "local", "") and same:
        return same
    if name in GENERIC:
        return []
    if recv not in ("", "local") and (name in GENERIC or len(cands) > 3):
        return []  # shortcut: attribute call on an unknown object with a common name is not followed
    return cands


def notify_task_map():
    """NotifyEventType member -> email tasks, from get_user_event_map/get_admin_event_map + handler bodies."""
    out = defaultdict(set)
    for sub, getter in (("user_email", "get_user_event_map"), ("admin_email", "get_admin_event_map")):
        tree = TREES[f"plugins.{sub}.plugin"]
        fn = next(n for n in tree.body if getattr(n, "name", None) == getter)
        d = next(n for n in ast.walk(fn) if isinstance(n, ast.Dict))
        handlers = {h.name: h for h in TREES[f"plugins.{sub}.notify_events"].body if isinstance(h, ast.FunctionDef)}
        for k, v in zip(d.keys, d.values):
            ev, h = k.attr, ast.unparse(v).strip("()")
            for n in ast.walk(handlers[h]):
                if isinstance(n, ast.Attribute) and n.attr in ("delay", "apply_async"):
                    out[ev].add(ast.unparse(n.value))
    return out


def run(start, maxd, skip, why):
    load()
    mod, qual = start.split(":")
    starts = [c for c in DEFS[qual.split(".")[-1]] if c[0] == mod and c[1] == qual]
    seen = set()
    found = {}
    frontier = [(c, 0, [f"{c[0]}:{c[1]}"]) for c in starts]
    while frontier:
        (m, q, node), d, path = frontier.pop(0)
        if (m, q) in seen:
            continue
        seen.add((m, q))
        ends, callees = analyze(m, node)
        if m.startswith("webhook.") or m.startswith("graphql.webhook"):
            # webhook lookup/transport internals: not domain emissions; delivery tasks recorded, not followed
            ends = {e for e in ends if e[0] == "TASK"}
            if q != "handle_transaction_request_task":  # shortcut: the one transport task that re-enters payment code
                callees = [c for c in callees if c[1] == "handle_transaction_request_task"]
        for e in ends:
            found.setdefault(e, path)
        if d >= maxd:
            continue
        for recv, name in callees:
            if name in skip:
                continue
            for c in resolve(m, recv, name):
                if (c[0], c[1]) not in seen:
                    frontier.append((c, d + 1, path + [f"{c[0]}:{c[1]}"]))
    # notify event -> email Celery task through the plugins' event maps (registry indirection)
    nmap = notify_task_map()
    for (k, v), path in list(found.items()):
        if k == "NOTIFY" and v in nmap:
            for t in nmap[v]:
                found.setdefault(("TASK", t), path + [f"<notify map {v}>"])
    for (k, v), path in sorted(found.items()):
        if k == "HOOK" and not why:
            continue
        print(f"{k}\t{v}" + (f"\t{' > '.join(path)}" if why else ""))
    print(f"# {len(seen)} functions visited", file=sys.stderr)


if __name__ == "__main__":
    a = sys.argv[1:]
    skip = set()
    if "--skip" in a:
        i = a.index("--skip")
        skip = set(a[i + 1].split(","))
        del a[i:i + 2]
    why = "--why" in a
    a = [x for x in a if x != "--why"]
    run(a[0], int(a[1]) if len(a) > 1 else 6, skip, why)
