"""Shared helpers for the cold-scan pattern tables."""
import re

CODE = {"java": ("java", "kotlin", "scala"), "cs": ("csharp",), "go": ("go",), "py": ("python",),
        "ts": ("ts", "js"), "cfg": ("yaml", "props")}
Q = r"""['"`]"""
LIT = r"""['"`]([^'"`\n]+)['"`]"""


def P(pid, langs, role, broker, call, name=None, requires=None):
    """call: regex that marks the site; name: regex whose group 1 is the literal (searched in a window starting
    at the call; None = group 1 of `call` itself); requires: substrings, one must appear in the file."""
    return dict(id=pid, langs=CODE[langs], role=role, broker=broker, call=re.compile(call),
                name=re.compile(name) if name else None, requires=requires)
