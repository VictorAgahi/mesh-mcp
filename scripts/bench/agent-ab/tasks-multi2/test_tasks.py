#!/usr/bin/env python3
"""Self-tests of tasks.py (stdlib only; nothing is spent, no clone of the benchmark repositories is needed).

    python3 -I scripts/bench/agent-ab/tasks-multi2/test_tasks.py
"""
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tasks  # noqa: E402

BY_ID = {t["id"]: t for t in tasks.TASKS}
MINI = {"mode": "f1", "expected": [f"E{i} handle R" for i in range(20)]}


class Verdict(unittest.TestCase):
    def test_exact_needs_the_whole_set(self):
        t = BY_ID["MM1"]
        self.assertEqual(len(t["expected"]), 8)
        self.assertTrue(tasks.verdict(t, "\n".join(t["expected"]))[0])
        self.assertFalse(tasks.verdict(t, "\n".join(t["expected"][1:]))[0])  # one missing
        self.assertFalse(tasks.verdict(t, "\n".join(t["expected"]) + "\nPayments MemberCreatedIntegrationEvent UserAccess")[0])
        self.assertFalse(tasks.verdict(t, "")[0])

    def test_exact_ignores_case_bullets_backticks_and_slashes(self):
        t = BY_ID["DR1"]
        text = "\n".join("- `./" + x.upper() + "/`" if i % 2 else "* " + x for i, x in enumerate(t["expected"]))
        self.assertTrue(tasks.verdict(t, text)[0])

    def test_raise_reads_as_publish(self):
        t = {"mode": "exact", "expected": ["E publish M"]}
        self.assertTrue(tasks.verdict(t, "E raise M")[0])
        self.assertFalse(tasks.verdict(t, "E handle M")[0])

    def test_behavioural_verbs_read_as_the_frozen_ones(self):
        t = {"mode": "exact", "expected": ["E publish M", "E handle M"]}
        self.assertTrue(tasks.verdict(t, "E produce M\nE react M")[0])
        self.assertTrue(tasks.verdict(t, "E record M\nE react M")[0])
        self.assertFalse(tasks.verdict(t, "E react M\nE react M")[0])
        self.assertTrue(tasks.verdict(BY_ID["DR2"], "\n".join(x.replace(" publish ", " produce ").replace(" handle ", " react ")
                                                              for x in BY_ID["DR2"]["expected"]))[0])

    def test_prompts_name_no_mechanism_and_no_class(self):
        for t in tasks.TASKS:
            self.assertEqual([w for w in tasks.FORBIDDEN if w in t["prompt"]], [], t["id"])
            self.assertEqual(tasks.named_classes(t), [], t["id"])
        decoy = {"prompt": "Look at OrderPlacedNotificationHandler and AddDomainEvent."}  # the checks do fire
        self.assertEqual(tasks.named_classes(decoy), ["AddDomainEvent", "OrderPlacedNotificationHandler"])
        self.assertIn("AddDomainEvent", [w for w in tasks.FORBIDDEN if w in decoy["prompt"]])
        for word in ("Saga", "handlers", "PROJECTOR", "INotification", "a domainevent", "ordersaga"):  # lower, upper, plural
            self.assertTrue(tasks.banned_words({"prompt": f"x {word} y"}), word)
        self.assertEqual(tasks.banned_words({"prompt": "a notification, an aggregate, a read model"}), [])
        for t in tasks.TASKS:
            self.assertEqual(tasks.banned_words(t), [], t["id"])

    def test_decoys_are_not_accepted(self):
        # a subscription without a handler and an event nobody publishes (MM1), a handler with no publisher (DR1)
        self.assertFalse(tasks.verdict(BY_ID["MM1"], "\n".join(BY_ID["MM1"]["expected"]) +
                                       "\nAdministration MeetingGroupProposalAcceptedIntegrationEvent Payments")[0])
        self.assertFalse(tasks.verdict(BY_ID["DR1"], "\n".join(BY_ID["DR1"]["expected"]) +
                                       "\ndrestaurant-customer CustomerOrderRejectedEvent drestaurant-order")[0])

    def test_f1_threshold_is_inclusive(self):
        nineteen = "\n".join(MINI["expected"][:19]) + "\nE99 handle R"  # p = r = 0.95: f1 exactly the threshold
        ok, d = tasks.verdict(MINI, nineteen)
        self.assertTrue(ok)
        self.assertEqual((d["precision"], d["recall"], d["f1"]), (0.95, 0.95, 0.95))
        self.assertFalse(tasks.verdict(MINI, "\n".join(MINI["expected"][:18]) + "\nE98 handle R\nE99 handle R")[0])  # p = r = 0.9
        self.assertFalse(tasks.verdict(MINI, "")[0])

    def test_f1_on_the_real_inventories(self):
        for tid, size in (("MM2", 99), ("DR2", 52)):
            t = BY_ID[tid]
            self.assertEqual(len(t["expected"]), size)
            full = "\n".join(t["expected"])
            self.assertTrue(tasks.verdict(t, full)[0])
            cut = len(t["expected"]) // 20  # a twentieth missing: recall about 0.96, f1 about 0.98
            self.assertTrue(tasks.verdict(t, "\n".join(t["expected"][cut:]))[0])
            self.assertFalse(tasks.verdict(t, "\n".join(t["expected"][3 * cut:]))[0])  # a third missing
            self.assertFalse(tasks.verdict(t, full + "\n" + "\n".join(f"X{i} handle Y" for i in range(len(t["expected"]))))[0])


class Family(unittest.TestCase):
    def test_mm2_without_the_17_projector_lines_fails(self):
        t = BY_ID["MM2"]
        ok, d = tasks.verdict(t, "\n".join(t["expected"][:-17]))  # 82 of 99: precision 1.0, recall 0.828
        self.assertFalse(ok)
        self.assertEqual(d["f1"], 0.906)


class Cli(unittest.TestCase):
    def run_check(self, task, text):
        with tempfile.TemporaryDirectory() as d:
            answer = Path(d) / "ANSWER.txt"
            answer.write_text(text)
            p = subprocess.run([sys.executable, "-I", tasks.__file__, "check", task, str(answer)],
                               capture_output=True, text=True)
        return p.returncode, json.loads(p.stdout)

    def test_exit_code_and_json(self):
        code, out = self.run_check("MM1", "\n".join(BY_ID["MM1"]["expected"]))
        self.assertEqual((code, out["ok"]), (0, True))
        code, out = self.run_check("MM1", "\n".join(BY_ID["MM1"]["expected"][1:]))
        self.assertEqual((code, out["ok"], out["missing"]), (1, False, [BY_ID["MM1"]["expected"][0].lower()]))
        code, out = self.run_check("DR2", "\n".join(BY_ID["DR2"]["expected"]))
        self.assertEqual((code, out["f1"]), (0, 1.0))


class Split(unittest.TestCase):
    def test_split_is_deterministic_and_tree_equal(self):
        env = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull,
               "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@invalid", "GIT_COMMITTER_NAME": "t",
               "GIT_COMMITTER_EMAIL": "t@invalid"}
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / "src"
            (src / "lib" / "a").mkdir(parents=True)
            (src / "lib" / "a" / "x.kt").write_text("class X\n")
            (src / "lib" / "a" / ".gitignore").write_text("x.kt\n")  # a tracked file the ignore file names
            run = lambda *a: subprocess.run(["git", "-C", str(src), *a], check=True, capture_output=True, text=True, env=env).stdout.strip()
            run("init", "-q", "-b", "main")
            run("add", "-A", "-f")
            run("commit", "-q", "-m", "c")
            sha = run("rev-parse", "HEAD")
            saved = tasks.SYSTEMS
            tasks.SYSTEMS = {"s": {"clone": "src", "commit": sha, "splits": {"a": "lib/a"}}}
            try:
                one = tasks.split(src, Path(d) / "w1" / "a", "s", "a")
                two = tasks.split(src, Path(d) / "w2" / "a", "s", "a")
                self.assertEqual(one, two)
                self.assertTrue((Path(d) / "w1" / "a" / "x.kt").is_file())
            finally:
                tasks.SYSTEMS = saved


class Frozen(unittest.TestCase):
    def test_selftest(self):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            tasks.selftest()
        self.assertIn("selftest ok", out.getvalue())

    def test_pinned_shas_and_sizes(self):
        self.assertEqual(tasks.SYSTEMS["mmddd"]["commit"][:7], "91c8ef2")
        self.assertEqual(tasks.SYSTEMS["drestaurant"]["commit"][:7], "920248e")
        self.assertEqual({k: len(t["expected"]) for k, t in BY_ID.items()}, {"MM1": 8, "MM2": 99, "DR1": 21, "DR2": 52})
        self.assertEqual(sum(map(len, tasks.SPLIT_COMMITS.values())), 13)


if __name__ == "__main__":
    unittest.main()
