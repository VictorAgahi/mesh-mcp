"""Entry points that statically reach a set of functions (reverse BFS, branch-insensitive).

python3 entries.py <name> [<name> ...] [--skip a,b] [--dump-edges]
Entries: GraphQL classes (graphql/**), Celery tasks (@app.task), Django views in *views.py,
manage.py commands. Name-based: collisions must be pruned by hand (--skip).
"""
import ast
import os
import sys

from refs import ROOT, index, src_files

GENERIC = {"perform_mutation", "mutate", "save", "post_save_action", "clean_input",
           "success_response", "__init__", "handle", "resolve", "webhook", "process_response",
           "process_responses", "inner", "wrapper", "get", "post", "run", "call", "execute",
           "update", "create", "delete", "clean", "validate"}


def celery_tasks():
    out = set()
    for p in src_files():
        try:
            tree = ast.parse(open(p, encoding="utf-8").read())
        except SyntaxError:
            continue
        for n in ast.walk(tree):
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for d in n.decorator_list:
                    t = ast.unparse(d)
                    if "app.task" in t or "shared_task" in t:
                        out.add(n.name)
    return out


_OWN = None


def own_methods():
    """{(module, top-level class): names of the methods it defines}: `cls.x()` / `self.x()` with x defined there is the class's own
    method, not the module-level function of the same name (the collision that made OrderBulkCreate look like an emitter)."""
    global _OWN
    if _OWN is None:
        _OWN = {}
        for p in src_files():
            mod = os.path.relpath(p, ROOT)[:-3].replace("/", ".")
            try:
                tree = ast.parse(open(p, encoding="utf-8").read())
            except SyntaxError:
                continue
            for c in tree.body:
                if isinstance(c, ast.ClassDef):
                    _OWN[(mod, c.name)] = {n.name for n in ast.walk(c) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    return _OWN


SKIP_OWN = False  # derive_saleor.py --collisions turns it on to list the entries that depend on an own-method name match


def callers(name):
    out = set()
    for f, ln, q, kind, recv, n in index():
        if n != name or kind == "str" or ":" not in q:
            continue
        mod, path = q.split(":", 1)
        if SKIP_OWN and kind == "attr" and recv in ("cls", "self") and n in own_methods().get((mod, path.split(".")[0]), ()):
            continue
        if "Meta" in path.split("."):
            continue  # webhook_events_info annotation in a mutation's Meta: documentation, not an emission
        last = path.split(".")[-1]
        if last[:1].isupper() and not mod.startswith("graphql."):
            continue  # class-body reference (maps, annotations)
        out.add((q, f"{f}:{ln}"))
    return out


def run(starts, skip, maxd=60):
    tasks = celery_tasks()
    entries, edges = {}, []
    seen = set(starts)
    frontier = [(s, 0) for s in starts]
    while frontier:
        name, d = frontier.pop(0)
        for q, loc in sorted(callers(name)):
            mod, path = q.split(":", 1)
            parts = path.split(".")
            edges.append((name, q, loc))
            if mod.startswith("graphql.") and parts[0][:1].isupper():
                entries.setdefault(f"graphql {parts[0]}", loc)
                continue
            fn = parts[-1]
            if fn in tasks:
                entries.setdefault(f"task {mod}.{fn}", loc)
            if mod.endswith("views") or ".management.commands." in mod:
                entries.setdefault(f"view {mod}.{fn}", loc)
            if fn in GENERIC or fn in skip or fn in seen or d + 1 >= maxd:
                continue
            seen.add(fn)
            frontier.append((fn, d + 1))
    return entries, edges


if __name__ == "__main__":
    args = sys.argv[1:]
    skip = set()
    if "--skip" in args:
        i = args.index("--skip")
        skip = set(args[i + 1].split(","))
        del args[i:i + 2]
    dump = "--dump-edges" in args
    args = [a for a in args if a != "--dump-edges"]
    entries, edges = run(args, skip)
    if dump:
        for a, q, loc in edges:
            print(f"EDGE {a} <- {q} [{loc}]")
    for e, loc in sorted(entries.items()):
        print(f"{e}\t[{loc}]")
    print(f"# {len(entries)} entries, {len(edges)} edges", file=sys.stderr)
