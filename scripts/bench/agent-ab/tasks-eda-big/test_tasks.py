#!/usr/bin/env python3
"""Self-tests of tasks.py and truth/entries.py (stdlib only; nothing is spent, no clone of the three projects is needed).

    python3 -I scripts/bench/agent-ab/tasks-eda-big/test_tasks.py
"""
import ast
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tasks  # noqa: E402


class Verdict(unittest.TestCase):
    def test_f1_of_a_partial_answer(self):
        want = tasks.expected("E4")
        ok, d = tasks.verdict("E4", "\n".join(want[:8]))
        self.assertFalse(ok)
        self.assertEqual((d["precision"], d["recall"], d["f1"]), (1.0, 0.5, round(2 * 0.5 / 1.5, 3)))

    def test_extra_rows_cost_precision(self):
        want = tasks.expected("E2")
        ok, d = tasks.verdict("E2", "\n".join(want + [f"graphql Nope{i}" for i in range(len(want))]))
        self.assertFalse(ok)
        self.assertEqual((d["precision"], d["recall"]), (0.5, 1.0))

    def test_ignored_rows_are_neither_rewarded_nor_penalised(self):
        want, ign = tasks.expected("E2"), tasks.ignored("E2")
        self.assertEqual(ign, ["view saleor.plugins.views.handle_plugin_per_channel_webhook", "view saleor.plugins.views.handle_plugin_webhook"])
        self.assertEqual(tasks.verdict("E2", "\n".join(want + ign))[1]["f1"], 1.0)
        self.assertEqual(tasks.verdict("E2", "\n".join(want[1:] + ign))[1]["recall"], round(1 - 1 / len(want), 3))
        self.assertEqual(tasks.verdict("E2", "\n".join(ign))[1]["n_answer"], 0)

    def test_normalisation(self):
        want = tasks.expected("E6")
        text = "\n".join("- `" + x.upper() + "`" if i % 2 else "* " + x for i, x in enumerate(want))
        self.assertTrue(tasks.verdict("E6", text)[0])

    def test_a_known_miss_is_reported_not_hidden(self):
        # the shortcut the annotations offer: Meta `webhook_events_info` names only a few mutations, the truth has many
        _, d = tasks.verdict("E2", "graphql CheckoutComplete\ngraphql OrderCreateFromCheckout\ngraphql TransactionEventReport")
        self.assertEqual(d["precision"], 1.0)
        self.assertLess(d["recall"], 0.25)

    def test_check_exit_status(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d, "ANSWER.txt")
            f.write_text("\n".join(tasks.expected("E5")))
            argv, out = sys.argv, io.StringIO()
            sys.argv = ["tasks.py", "check", "E5", str(f)]
            try:
                with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as cm:
                    tasks.main()
            finally:
                sys.argv = argv
            self.assertEqual(cm.exception.code, 0)
            self.assertEqual(json.loads(out.getvalue())["f1"], 1.0)

    def test_selftest(self):
        with contextlib.redirect_stdout(io.StringIO()):
            tasks.selftest()


class Build(unittest.TestCase):
    """`build` on a hand-written repository: agent files go, everything else stays byte for byte, the commit is reproducible."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.clone = d / "clone"
        self.clone.mkdir()
        env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}
        files = {"src/a.py": "x = 1\n", "README.md": "r\n", "AGENTS.md": "a\n", "docs/AGENTS.md": "a\n", ".cursor/rules/r.mdc": "r\n",
                 ".claude/rules/c.md": "c\n", "src/agents/keep.py": "k\n", "app/agents.md/route.ts": "r\n"}
        for p, t in files.items():
            (self.clone / p).parent.mkdir(parents=True, exist_ok=True)
            (self.clone / p).write_text(t)
        os.symlink("AGENTS.md", self.clone / "CLAUDE.md")
        for c in (["init", "-q"], ["add", "-A", "-f"], ["commit", "-q", "-m", "x"]):
            subprocess.run(["git", "-C", str(self.clone), *c], check=True, capture_output=True, env=env)
        self.sha = subprocess.run(["git", "-C", str(self.clone), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
        self.old = dict(tasks.COMMITS)
        tasks.COMMITS["saleor"] = self.sha

    def tearDown(self):
        tasks.COMMITS.update(self.old)
        self.tmp.cleanup()

    def test_agent_files_are_left_out_and_the_commit_is_reproducible(self):
        d = Path(self.tmp.name)
        c1, dropped = tasks.build(self.clone, d / "one", "saleor")
        c2, _ = tasks.build(self.clone, d / "two", "saleor")
        self.assertEqual(c1, c2)
        self.assertEqual(dropped, 5)  # AGENTS.md, docs/AGENTS.md, CLAUDE.md (link), .cursor/..., .claude/...
        got = sorted(subprocess.run(["git", "-C", str(d / "one"), "ls-files"], capture_output=True, text=True, check=True).stdout.split())
        self.assertEqual(got, ["README.md", "app/agents.md/route.ts", "src/a.py", "src/agents/keep.py"])
        self.assertEqual((d / "one" / "src" / "a.py").read_text(), "x = 1\n")


class Truth(unittest.TestCase):
    """truth/entries.py on a hand-written package: a direct emitter is a seed, a set lookup and a Meta annotation are not."""

    SRC = {
        "order/actions.py": """
            FOR_PAID = {EventType.ORDER_UPDATED}
            def lookup_only(order):
                return get_webhooks(FOR_PAID)
            def emit(order):
                call_order_event(manager, EventType.ORDER_UPDATED, order)
            def helper(order):
                emit(order)
            def only_looks_up(order):
                lookup_only(order)
        """,
        "graphql/order/mutations/a.py": """
            class Direct(Mutation):
                class Meta:
                    webhook_events_info = [EventType.ORDER_UPDATED]
                @classmethod
                def perform_mutation(cls):
                    helper(1)
            class Annotated(Mutation):
                class Meta:
                    webhook_events_info = [EventType.ORDER_UPDATED]
                @classmethod
                def perform_mutation(cls):
                    return None
            class Lookup(Mutation):
                @classmethod
                def perform_mutation(cls):
                    only_looks_up(1)
        """,
        "order/tasks.py": """
            @app.task
            def send(ids):
                emit(ids)
            @app.task
            def quiet(ids):
                lookup_only(ids)
        """,
    }

    def test_reverse_closure(self):
        with tempfile.TemporaryDirectory() as d:
            for rel, text in self.SRC.items():
                p = Path(d, "saleor", rel)
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(textwrap.dedent(text))
            code = ("import sys; sys.path.insert(0, %r); import entries; e, _ = entries.run(['ORDER_UPDATED'], set()); "
                    "print(sorted(k for k in e))" % os.path.join(HERE, "truth"))
            out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True,
                                 env={**os.environ, "SALEOR_SRC": d}).stdout
        self.assertEqual(ast.literal_eval(out), ["graphql Direct", "task order.tasks.send"])  # not Annotated, Lookup, quiet


if __name__ == "__main__":
    unittest.main()
