"""Reference index over saleor non-test source (truth helper, no graph tool).

Usage: python3 -I refs.py <name> [<name> ...]   -> every enclosing def/class that references
the name (bare call, attribute access, or passed as a value), with receiver text.
Also importable: index() -> list of (file, line, enclosing_qualname, kind, receiver, name).
"""
import ast
import os
import sys

ROOT = os.path.join(os.environ.get("SALEOR_SRC", os.path.expanduser("~/bench-big/src-eda/saleor")), "saleor")


def src_files():
    for d, ds, fs in os.walk(ROOT):
        ds[:] = [x for x in ds if x not in ("tests", "migrations", "__pycache__")]
        for f in fs:
            if f.endswith(".py") and not f.startswith("test_") and f != "conftest.py":
                yield os.path.join(d, f)


class V(ast.NodeVisitor):
    def __init__(self, rel):
        self.rel, self.stack, self.out = rel, [], []

    def _scope(self, node):
        self.stack.append(node.name)
        self.generic_visit(node)
        self.stack.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scope

    def _q(self):
        mod = self.rel[:-3].replace("/", ".")
        return mod + (":" + ".".join(self.stack) if self.stack else "")

    def visit_Name(self, node):
        self.out.append((self.rel, node.lineno, self._q(), "name", "", node.id))

    def visit_Attribute(self, node):
        try:
            recv = ast.unparse(node.value)
        except Exception:
            recv = "?"
        self.out.append((self.rel, node.lineno, self._q(), "attr", recv, node.attr))
        self.generic_visit(node)

    def visit_Constant(self, node):
        if isinstance(node.value, str) and node.value.isidentifier():
            self.out.append((self.rel, node.lineno, self._q(), "str", "", node.value))


_IDX = None


def index():
    global _IDX
    if _IDX is None:
        _IDX = []
        for p in src_files():
            rel = os.path.relpath(p, ROOT)
            try:
                tree = ast.parse(open(p, encoding="utf-8").read())
            except SyntaxError:
                continue
            v = V(rel)
            v.visit(tree)
            _IDX.extend(v.out)
    return _IDX


def refs(name, kinds=("name", "attr", "str")):
    return [r for r in index() if r[5] == name and r[3] in kinds]


if __name__ == "__main__":
    for n in sys.argv[1:]:
        for r in refs(n):
            print(f"{r[0]}:{r[1]}\t{r[2]}\t{r[3]}\t{r[4]}.{r[5]}" if r[4] else f"{r[0]}:{r[1]}\t{r[2]}\t{r[3]}\t{r[5]}")
