#!/usr/bin/env python3
"""Self-tests of tasks.py and truth.py (stdlib only; nothing is spent, no clone of kubernetes and no Go toolchain needed).

    python3 -I scripts/bench/agent-ab/tasks-k8s/test_tasks.py
"""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tasks  # noqa: E402
import truth  # noqa: E402


class Verdict(unittest.TestCase):
    def test_f1_of_a_partial_answer(self):
        want = tasks.expected("M2")
        ok, d = tasks.verdict("M2", "\n".join(want[:11]))
        self.assertFalse(ok)
        self.assertEqual((d["precision"], d["recall"]), (1.0, 0.5))
        self.assertEqual(d["f1"], round(2 * 0.5 / 1.5, 3))

    def test_extra_lines_cost_precision(self):
        want = tasks.expected("T1")
        ok, d = tasks.verdict("T1", "\n".join(want + ["k8s.io/nope/" + str(i) for i in range(len(want))]))
        self.assertFalse(ok)
        self.assertEqual((d["precision"], d["recall"]), (0.5, 1.0))

    def test_normalisation(self):
        want = tasks.expected("T3")
        text = "\n".join("- `./" + x.upper() + "/`" if i % 2 else "* " + x for i, x in enumerate(want))
        self.assertTrue(tasks.verdict("T3", text)[0])

    def test_check_exit_status(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d, "ANSWER.txt")
            f.write_text("\n".join(tasks.expected("M2")))
            argv, out = sys.argv, io.StringIO()
            sys.argv = ["tasks.py", "check", "M2", str(f)]
            try:
                with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as cm:
                    tasks.main()
            finally:
                sys.argv = argv
            self.assertEqual(cm.exception.code, 0)
            self.assertEqual(json.loads(out.getvalue())["f1"], 1.0)


class Truth(unittest.TestCase):
    """The graph functions on a hand-written four-package graph: a -> b -> c, d -> c, vendor relay v -> c, e -> v."""

    PK = {p: {"Imports": i, "Module": {"Path": m}} for p, i, m in [
        ("k8s.io/a/x", ["k8s.io/b/y"], "k8s.io/a"), ("k8s.io/b/y", ["k8s.io/c/z"], "k8s.io/b"),
        ("k8s.io/c/z", [], "k8s.io/c"), ("k8s.io/d/w", ["k8s.io/c/z"], "k8s.io/d"),
        ("vendor/v", ["k8s.io/c/z"], "v"), ("k8s.io/e/u", ["vendor/v"], "k8s.io/e")]}
    UNI = {p for p in PK if p != "vendor/v"}

    def test_dependents_pass_through_a_relay_outside_the_universe(self):
        d = truth.dependents(self.PK, self.UNI, "k8s.io/c/z")
        self.assertEqual(sorted(d), ["k8s.io/a/x", "k8s.io/b/y", "k8s.io/d/w", "k8s.io/e/u"])
        self.assertEqual(d["k8s.io/a/x"], 2)

    def test_direct_importers_are_one_hop_only(self):
        self.assertEqual(truth.direct(self.PK, self.UNI, "k8s.io/c/z"), ["k8s.io/b/y", "k8s.io/d/w"])

    def test_module_closure_and_edges(self):
        edges = truth.module_edges(self.PK, self.UNI)
        self.assertEqual(edges, {("k8s.io/a", "k8s.io/b"), ("k8s.io/b", "k8s.io/c"), ("k8s.io/d", "k8s.io/c")})
        dist, inside = truth.module_closure(edges, "k8s.io/c")
        self.assertEqual(dist, {"k8s.io/c": 0, "k8s.io/b": 1, "k8s.io/d": 1, "k8s.io/a": 2})
        self.assertEqual(inside, sorted(edges))

    def test_pick_skips_out_of_range_and_taken(self):
        sizes = [("p1", 1295), ("p2", 90), ("p3", 264), ("p4", 300)]
        self.assertEqual(truth.pick(sizes, set()), "p3")
        self.assertEqual(truth.pick(sizes, {"p3"}), "p4")


if __name__ == "__main__":
    unittest.main()
