#!/usr/bin/env python3
"""Self-tests of run.py with a fake `claude` (stdlib only; nothing is spent).

    python3 -I scripts/bench/agent-ab/test_run.py
"""
import argparse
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
import run  # noqa: E402

FAKE_CLAUDE = """#!{py}
import json
print(json.dumps({{"type": "assistant", "message": {{"content": [{{"type": "tool_use", "name": "Read"}}]}}}}))
print(json.dumps({{"type": "result", "is_error": False, "num_turns": 2, "total_cost_usd": 0.1,
                  "usage": {{"input_tokens": 5, "output_tokens": 6}}, "result": "done"}}))
"""


def args(claude, **kw):
    d = dict(claude=claude, output_format="stream-json", permission_mode="plan", model=None, max_budget_usd=1.0,
             timeout=30, reset_worktree=False, claude_arg=None, results="/tmp/unused.jsonl", mesh_binary="/x/mesh-mcp",
             mesh_config="/x/c.toml", routing_file=None, exclude_claude_md=None)
    d.update(kw)
    return argparse.Namespace(**d)


class Execute(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.claude = d / "claude"
        self.claude.write_text(FAKE_CLAUDE.format(py=sys.executable))
        self.claude.chmod(0o755)
        self.repo = d / "repo"
        self.repo.mkdir()
        for c in (["init", "-q"], ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x"]):
            subprocess.run(["git", "-C", str(self.repo), *c], check=True, capture_output=True)

    def tearDown(self):
        self.tmp.cleanup()

    def task(self, **kw):
        return dict({"id": "T1", "prompt": "p", "repo": str(self.repo)}, **kw)

    RUN = {"task": "T1", "arm": "A", "rep": 0, "order": 0}

    def test_paid_row_survives_success_cmd_timeout(self):
        run.SUCCESS_TIMEOUT_S = 1
        try:
            row = run.execute(self.RUN, self.task(success_cmd="sleep 5"), args(str(self.claude)))
        finally:
            run.SUCCESS_TIMEOUT_S = 600
        self.assertEqual(row["status"], "ok")  # a rerun must not pay twice
        self.assertEqual((row["input_tokens"], row["tool_calls"]), (5, 1))
        self.assertIn("success_cmd", row["error"])
        self.assertIsNone(row["success"])

    def test_success_cmd_result(self):
        self.assertTrue(run.execute(self.RUN, self.task(success_cmd="true"), args(str(self.claude)))["success"])
        self.assertFalse(run.execute(self.RUN, self.task(success_cmd="false"), args(str(self.claude)))["success"])

    def test_prepare_failure_is_a_row_not_a_crash(self):
        row = run.execute(self.RUN, self.task(repo=self.tmp.name + "/missing"), args(str(self.claude)))
        self.assertEqual(row["status"], "error")
        self.assertIn("prepare_repo", row["error"])
        self.assertNotIn("input_tokens", row)

    def test_dirty_tree_is_a_row(self):
        (self.repo / "f").write_text("x")
        row = run.execute(self.RUN, self.task(), args(str(self.claude)))
        self.assertIn("dirty", row["error"])

    def test_timeout_keeps_a_row(self):
        slow = Path(self.tmp.name) / "slow"
        slow.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(5)\n")
        slow.chmod(0o755)
        row = run.execute(self.RUN, self.task(), args(str(slow), timeout=1))
        self.assertEqual(row["status"], "timeout")


    def test_arm_c_sees_the_routing_text_and_leaves_no_file(self):
        routing = Path(self.tmp.name) / "routing.md"
        routing.write_text("ROUTE-ME")
        seen = Path(self.tmp.name) / "seen"
        spy = Path(self.tmp.name) / "spy"
        spy.write_text(f"#!{sys.executable}\nfrom pathlib import Path\np = Path('CLAUDE.md')\n"
                       f"Path({str(seen)!r}).write_text(p.read_text() if p.exists() else 'none')\n")
        spy.chmod(0o755)
        # ignored by git, so `git clean` alone would not remove it
        (self.repo / ".git" / "info" / "exclude").write_text("CLAUDE.md\n")
        run.execute(dict(self.RUN, arm="C"), self.task(), args(str(spy), routing_file=str(routing)))
        self.assertEqual(seen.read_text(), "ROUTE-ME")
        self.assertFalse((self.repo / "CLAUDE.md").exists())
        run.execute(self.RUN, self.task(), args(str(spy), routing_file=str(routing)))
        self.assertEqual(seen.read_text(), "none")

    def test_arm_c_never_overwrites_a_repository_file(self):
        routing = Path(self.tmp.name) / "routing.md"
        routing.write_text("ROUTE-ME")
        (self.repo / ".git" / "info" / "exclude").write_text("CLAUDE.md\n")
        (self.repo / "CLAUDE.md").write_text("theirs")
        row = run.execute(dict(self.RUN, arm="C"), self.task(), args(str(self.claude), routing_file=str(routing)))
        self.assertIn("routing file", row["error"])
        self.assertNotIn("input_tokens", row)
        self.assertEqual((self.repo / "CLAUDE.md").read_text(), "theirs")


class Isolation(unittest.TestCase):
    def test_paths_leaving_the_repository_are_reported(self):
        def event(command):
            return json.dumps({"type": "assistant", "message": {"content": [{"type": "tool_use", "input": {"command": command}}]}})
        inside = event("grep -rn '/publish/orders' /tmp/x/repo/src && cat /tmp/x/repo/a.py")
        self.assertEqual(run.outside_paths(inside, "/tmp/x/repo"), [])
        out = "\n".join([event("cat /Users/me/tasks.py"), event("ls ../other"), event("cat ~/secret /tmp/x/repo-2/a")])
        self.assertEqual(run.outside_paths(out, "/tmp/x/repo"),
                         ["../other", "/Users/me/tasks.py", "/tmp/x/repo-2/a", "~/secret"])

    def test_the_runner_builds_its_own_exclusion_setting(self):
        with tempfile.TemporaryDirectory() as w:
            for arm in "ABC":
                cmd = run.claude_cmd(arm, args("claude", exclude_claude_md=["/h/CLAUDE.md"]), {"prompt": "p"}, w)
                self.assertEqual(json.loads(cmd[cmd.index("--settings") + 1]), {"claudeMdExcludes": ["/h/CLAUDE.md"]})
            self.assertNotIn("--settings", run.claude_cmd("A", args("claude"), {"prompt": "p"}, w))

    def test_three_arms_rotate(self):
        runs = run.plan_runs([{"id": "T1"}], ["A", "B", "C"], 3)
        self.assertEqual("".join(r["arm"] for r in runs), "ABCBCACAB")


class ForcedArmsAndCeiling(Execute):
    def test_suffix_only_goes_to_its_arm(self):
        f = Path(self.tmp.name) / "d.txt"
        f.write_text("Call the tool X first.\n")
        a = args("claude", arm_suffix=[f"D={f}"])
        with tempfile.TemporaryDirectory() as w:
            self.assertEqual(run.claude_cmd("D", a, {"prompt": "p"}, w)[2], "p Call the tool X first.")
            self.assertEqual(run.claude_cmd("B", a, {"prompt": "p"}, w)[2], "p")
            self.assertEqual(run.claude_cmd("A", a, {"prompt": "p"}, w)[2], "p")

    def test_ceiling_stops_the_campaign_and_a_rerun_resumes(self):
        d = Path(self.tmp.name)
        (d / "t.json").write_text(json.dumps({"tasks": [self.task()]}))
        base = ["run.py", "--tasks", str(d / "t.json"), "--results", str(d / "r.jsonl"), "--arms", "A", "--reps", "4",
                "--claude", str(self.claude), "--max-budget-usd", "1", "--execute"]

        def go(ceiling):
            old, olde = sys.argv, dict(os.environ)
            sys.argv = base + ["--max-total-usd", ceiling]
            os.environ["MESH_AB_APPROVED_RUNS"] = "99"
            try:
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    return run.main()
            finally:
                sys.argv = old
                os.environ.clear()
                os.environ.update(olde)

        rows = lambda: len((d / "r.jsonl").read_text().splitlines())
        self.assertEqual(go("0.15"), 4)  # each fake run reports $0.1: the second one ends past the ceiling
        self.assertEqual(rows(), 2)
        self.assertEqual(go("0.25"), 4)  # resumes: $0.2 already spent, one more run fits, then it stops
        self.assertEqual(rows(), 3)
        self.assertEqual(go("0.5"), 0)  # the last one fits
        self.assertEqual(rows(), 4)


class Config(unittest.TestCase):
    def test_arm_b_gets_an_isolated_home(self):
        with tempfile.TemporaryDirectory() as w:
            path = run.mcp_config("B", args("claude"), {}, w)
            env = json.loads(path.read_text())["mcpServers"]["mesh-mcp"]["env"]
        self.assertTrue(env["HOME"].startswith(w))
        self.assertIn("MESH_AUDIT_DB", env)
        self.assertIn("MESH_SOCKET_PATH", env)

    def test_unsafe_args(self):
        self.assertTrue(run.unsafe_claude_args(["--dangerously-skip-permissions"]))
        self.assertTrue(run.unsafe_claude_args(["--permission-mode", "bypassPermissions"]))
        self.assertTrue(run.unsafe_claude_args(["--allowedTools", "Read", "Bash(git:*)"]))
        self.assertTrue(run.unsafe_claude_args(["--settings", "s.json"]))
        self.assertTrue(run.unsafe_claude_args(["--settings=s.json"]))
        self.assertFalse(run.unsafe_claude_args(["--permission-mode=plan", "--allowedTools", "Read"]))


class Main(unittest.TestCase):
    def main(self, extra, env=None):
        with tempfile.TemporaryDirectory() as d:
            tasks = Path(d) / "t.json"
            tasks.write_text(json.dumps({"tasks": [{"id": "T1", "prompt": "p", "repo": d}]}))
            argv = ["run.py", "--tasks", str(tasks), "--results", str(Path(d) / "r.jsonl"), "--arms", "A", *extra]
            old, olde = sys.argv, dict(os.environ)
            sys.argv = argv
            os.environ.update(env or {})
            try:
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    return run.main()
            except SystemExit as e:
                return e.code
            finally:
                sys.argv = old
                os.environ.clear()
                os.environ.update(olde)

    def test_dry_run_is_default(self):
        self.assertEqual(self.main([]), 0)

    def test_execute_needs_a_positive_budget(self):
        env = {"MESH_AB_APPROVED_RUNS": "99"}
        self.assertEqual(self.main(["--execute"], env), 3)
        self.assertEqual(self.main(["--execute", "--max-budget-usd", "0"], env), 2)  # exit 2 is intended: argparse usage error

    def test_execute_needs_approval(self):
        os.environ.pop("MESH_AB_APPROVED_RUNS", None)
        self.assertEqual(self.main(["--execute", "--max-budget-usd", "1", "--max-total-usd", "5"]), 3)

    def test_execute_needs_a_campaign_ceiling(self):
        self.assertEqual(self.main(["--execute", "--max-budget-usd", "1"], {"MESH_AB_APPROVED_RUNS": "99"}), 3)

    def test_unsafe_claude_arg_refused(self):
        self.assertEqual(self.main(["--claude-arg=--dangerously-skip-permissions"]), 3)


if __name__ == "__main__":
    unittest.main()
