#!/usr/bin/env python3
"""Self-tests of run.py with a fake `claude` (stdlib only; nothing is spent).

    python3 -I scripts/bench/agent-ab/test_run.py
"""
import argparse
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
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

    def test_success_cmd_json_is_kept_as_the_verdict(self):
        cmd = f"{sys.executable} -c \"import json; print(json.dumps({{'ok': False, 'f1': 0.906, 'missing': list(range(80)), 'extra': []}})); raise SystemExit(1)\""
        row = run.execute(self.RUN, self.task(success_cmd=cmd), args(str(self.claude)))
        self.assertFalse(row["success"])
        self.assertEqual((row["verdict"]["f1"], row["verdict"]["missing"], row["verdict"]["extra"]), (0.906, list(range(50)), []))
        self.assertIsNone(run.execute(self.RUN, self.task(success_cmd="echo not json"), args(str(self.claude)))["verdict"])

    def test_arm_t_row_records_the_disallowed_tools(self):
        row = run.execute(dict(self.RUN, arm="T"), self.task(), args(str(self.claude)))
        self.assertEqual((row["disallowed_tools"], row["forced"]), (["Grep", "Glob", "Bash", "Agent"], run.FORCED))
        self.assertNotIn("disallowed_tools", run.execute(dict(self.RUN, arm="F"), self.task(), args(str(self.claude))))

    def test_arm_m_writes_its_final_message_as_the_answer(self):
        self.claude.write_text(FAKE_CLAUDE.format(py=sys.executable).replace('"tool_use", "name": "Read"', '"text", "text": "hi"')
                               .replace('"result": "done"', '"result": "graphql A\\ngraphql B"'))
        row = run.execute(dict(self.RUN, arm="M"), self.task(success_cmd="cat ANSWER.txt"), args(str(self.claude)))
        self.assertEqual((row["status"], row["tool_calls"], row["no_tools_ok"]), ("ok", 0, True))
        self.assertEqual((self.repo / "ANSWER.txt").read_text(), "graphql A\ngraphql B\n")

    def test_arm_m_with_a_tool_call_is_not_a_valid_control(self):
        row = run.execute(dict(self.RUN, arm="M"), self.task(), args(str(self.claude)))  # the fake claude calls Read
        self.assertEqual((row["tool_calls"], row["no_tools_ok"]), (1, False))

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


class Workspace(unittest.TestCase):
    """A task whose `repo` is a directory of separate git repositories (`repos`)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.ws = d / "ws"
        self.shas = {}
        for name in ("alpha", "beta"):
            (self.ws / name).mkdir(parents=True)
            for c in (["init", "-q"], ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", name]):
                subprocess.run(["git", "-C", str(self.ws / name), *c], check=True, capture_output=True)
            self.shas[name] = run.git(self.ws / name, "rev-parse", "HEAD").stdout.strip()
        self.claude = d / "claude"
        self.claude.write_text(FAKE_CLAUDE.format(py=sys.executable))
        self.claude.chmod(0o755)
        # records the directory it runs in and the CLAUDE.md it finds there
        self.spy = d / "spy"
        self.seen = d / "seen"
        self.spy.write_text(f"#!{sys.executable}\nimport json\nfrom pathlib import Path\np = Path('CLAUDE.md')\n"
                            f"Path({str(self.seen)!r}).write_text(json.dumps([str(Path.cwd()), p.read_text() if p.exists() else 'none']))\n")
        self.spy.chmod(0o755)

    def tearDown(self):
        self.tmp.cleanup()

    RUN = {"task": "W1", "arm": "A", "rep": 0, "order": 0}

    def task(self, **kw):
        return dict({"id": "W1", "prompt": "p", "repo": str(self.ws), "repos": dict(self.shas)}, **kw)

    def test_the_agent_runs_in_the_workspace_and_every_child_is_recorded(self):
        run.execute(self.RUN, self.task(), args(str(self.spy)))
        self.assertEqual(json.loads(self.seen.read_text())[0], os.path.realpath(self.ws))
        row = run.execute(self.RUN, self.task(success_cmd="test -d alpha/.git && test -d beta/.git"), args(str(self.claude)))
        self.assertEqual(row["commit"], self.shas)
        self.assertTrue(row["success"])  # success_cmd runs in the workspace

    def test_every_child_is_reset_and_checked_at_its_own_commit(self):
        (self.ws / "beta" / "f").write_text("x")
        self.assertIn("beta", run.execute(self.RUN, self.task(), args(str(self.claude)))["error"])  # dirty
        row = run.execute(self.RUN, self.task(), args(str(self.claude), reset_worktree=True))
        self.assertEqual((row["status"], row["commit"]), ("ok", self.shas))
        self.assertFalse((self.ws / "beta" / "f").exists())
        row = run.execute(self.RUN, self.task(repos={"alpha": self.shas["alpha"], "beta": "0" * 40}), args(str(self.claude)))
        self.assertIn("prepare_repo", row["error"])
        self.assertNotIn("input_tokens", row)

    def test_a_stale_answer_never_reaches_the_next_run(self):
        (self.ws / "ANSWER.txt").write_text("old")
        row = run.execute(self.RUN, self.task(), args(str(self.claude)))
        self.assertIn("ANSWER.txt", row["error"])
        self.assertNotIn("input_tokens", row)
        run.execute(self.RUN, self.task(), args(str(self.claude), reset_worktree=True))
        self.assertFalse((self.ws / "ANSWER.txt").exists())

    def test_arm_c_writes_claude_md_at_the_workspace_root_and_removes_it(self):
        routing = Path(self.tmp.name) / "routing.md"
        routing.write_text("ROUTE-ME")
        run.execute(dict(self.RUN, arm="C"), self.task(), args(str(self.spy), routing_file=str(routing)))
        self.assertEqual(json.loads(self.seen.read_text())[1], "ROUTE-ME")
        self.assertFalse((self.ws / "CLAUDE.md").exists())
        self.assertFalse(any((self.ws / n / "CLAUDE.md").exists() for n in self.shas))

    def test_arm_c_refuses_an_existing_claude_md_even_with_reset(self):
        routing = Path(self.tmp.name) / "routing.md"
        routing.write_text("ROUTE-ME")
        (self.ws / "CLAUDE.md").write_text("theirs")
        for reset in (False, True):
            row = run.execute(dict(self.RUN, arm="C"), self.task(), args(str(self.claude), routing_file=str(routing), reset_worktree=reset))
            self.assertIn("CLAUDE.md", row["error"])
            self.assertNotIn("input_tokens", row)
            self.assertEqual((self.ws / "CLAUDE.md").read_text(), "theirs")

    def test_the_mesh_config_indexes_every_child_unless_the_task_names_one(self):
        with tempfile.TemporaryDirectory() as w:
            cfg = run.mesh_config_path(self.task(), args("claude"), w).read_text()
            for name in self.shas:
                self.assertIn(json.dumps(str(self.ws.resolve() / name)), cfg)
            self.assertEqual(cfg.count('"' + str(self.ws.resolve())), 2)  # the two roots, nothing else
            cmd = json.loads(run.mcp_config("B", args("claude"), self.task(), w).read_text())["mcpServers"]["mesh-mcp"]["args"]
            self.assertEqual(Path(cmd[1]).read_text(), cfg)
            self.assertEqual(run.mesh_config_path(self.task(mesh_config="/x/own.toml"), args("claude"), w), Path("/x/own.toml"))
            self.assertEqual(run.mesh_config_path({"repo": "/r"}, args("claude"), w), Path("/x/c.toml"))

    def test_outside_paths_are_relative_to_the_workspace(self):
        def event(command):
            return json.dumps({"type": "assistant", "message": {"content": [{"type": "tool_use", "input": {"command": command}}]}})
        out = event(f"grep -rn x {self.ws}/alpha/src {self.ws}/beta && cat {self.ws}/ANSWER.txt")
        self.assertEqual(run.outside_paths(out, str(self.ws)), [])
        self.assertEqual(run.outside_paths(event(f"cat {self.ws}-other/x"), str(self.ws)), [f"{self.ws}-other/x"])

    def test_a_sibling_read_from_inside_a_child_stays_in_the_workspace(self):
        def event(command):
            return json.dumps({"type": "assistant", "message": {"content": [{"type": "tool_use", "input": {"command": command}}]}})
        inside = event("cd alpha && grep -rn X ../beta ../beta/src ../")
        self.assertEqual(run.outside_paths(inside, str(self.ws), ("alpha", "beta")), [])
        out = event("cd alpha && cat ../Other ../../x ../.. && ls ../beta2")
        self.assertEqual(run.outside_paths(out, str(self.ws), ("alpha", "beta")), ["../..", "../../x", "../Other", "../beta2"])
        self.assertEqual(run.outside_paths(inside, str(self.ws)), ["../", "../beta", "../beta/src"])  # single repo: unchanged
        walk = event("cd .. && cd .. && cat meta/tasks.json; cd ..; cat second-pass-eda/out/E1.txt")
        self.assertEqual(run.outside_paths(walk, str(self.ws), ("alpha", "beta")), ["second-pass-eda/out/E1.txt", "tasks.json"])

    def test_reset_removes_stray_directories_but_never_follows_links_or_touches_children(self):
        elsewhere = Path(self.tmp.name) / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / "keep").write_text("k")
        (self.ws / ".claude" / "sub").mkdir(parents=True)
        (self.ws / ".claude" / "sub" / "f").write_text("x")
        (self.ws / "link").symlink_to(elsewhere)
        row = run.execute(self.RUN, self.task(), args(str(self.claude)))  # without reset: refused
        self.assertIn(".claude", row["error"])
        row = run.execute(self.RUN, self.task(), args(str(self.claude), reset_worktree=True))
        self.assertEqual(row["status"], "ok")
        self.assertEqual(sorted(p.name for p in self.ws.iterdir()), ["alpha", "beta"])
        self.assertEqual((elsewhere / "keep").read_text(), "k")
        (self.ws / "CLAUDE.md").write_text("theirs")
        (self.ws / ".claude").mkdir()
        row = run.execute(self.RUN, self.task(), args(str(self.claude), reset_worktree=True))
        self.assertIn("CLAUDE.md", row["error"])
        self.assertEqual((self.ws / "CLAUDE.md").read_text(), "theirs")

    def test_repos_must_name_child_directories(self):
        for bad in ({}, {"a/b": "x"}, {"..": "x"}, ["a"]):
            path = Path(self.tmp.name) / "t.json"
            path.write_text(json.dumps({"tasks": [dict(self.task(), repos=bad)]}))
            with self.assertRaises(SystemExit):
                run.load_tasks(path)
        path.write_text(json.dumps({"tasks": [self.task()]}))
        self.assertEqual(run.load_tasks(path)[0]["repos"], self.shas)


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

    def test_only_arm_f_names_the_tool_and_it_has_the_server(self):
        with tempfile.TemporaryDirectory() as w:
            prompts = {}
            for arm in "ABCF":
                cmd = run.claude_cmd(arm, args("claude"), {"id": "T1", "prompt": "Q?", "repo": w}, w)
                prompts[arm] = cmd[cmd.index("-p") + 1]
                servers = json.loads(Path(cmd[cmd.index("--mcp-config") + 1]).read_text())["mcpServers"]
                self.assertEqual(list(servers), [] if arm == "A" else ["mesh-mcp"], arm)
            self.assertEqual({prompts[a] for a in "ABC"}, {"Q?"})
            self.assertEqual(prompts["F"], "Q?" + run.FORCED)
            self.assertIn("mcp__mesh-mcp__", run.FORCED)

    def test_arm_f_needs_the_mesh_binary(self):
        with tempfile.TemporaryDirectory() as w:
            tasks = Path(w) / "t.json"
            tasks.write_text(json.dumps({"tasks": [{"id": "T1", "prompt": "Q", "repo": w}]}))
            err = io.StringIO()
            with contextlib.redirect_stderr(err), mock.patch.object(sys, "argv", ["run.py", "--tasks", str(tasks), "--arms", "A", "F",
                                                                                     "--results", str(Path(w) / "r" / "x.jsonl")]):
                with self.assertRaises(SystemExit):
                    run.main()
            self.assertIn("arms B, C, F and T need --mesh-binary", err.getvalue())  # refused for the binary, not as an unknown arm

    def test_an_f_row_records_the_forced_sentence(self):
        with tempfile.TemporaryDirectory() as w:
            bad = Path(w) / "missing"  # prepare_repo fails: the row is built without spending
            row = run.execute({"task": "T1", "arm": "F", "rep": 0, "order": 0}, {"id": "T1", "prompt": "Q", "repo": str(bad)}, args("claude"))
            self.assertEqual(row["forced"], run.FORCED)
            row = run.execute({"task": "T1", "arm": "B", "rep": 0, "order": 0}, {"id": "T1", "prompt": "Q", "repo": str(bad)}, args("claude"))
            self.assertNotIn("forced", row)

    def test_an_h_run_without_context_is_a_row_and_spends_nothing(self):
        with tempfile.TemporaryDirectory() as w:
            row = run.execute({"task": "T1", "arm": "H", "rep": 0, "order": 0}, {"id": "T1", "prompt": "Q", "repo": w}, args("claude"))
            self.assertEqual((row["status"], row["context_chars"]), ("error", 0))
            self.assertIn("no `context`", row["error"])
            self.assertNotIn("forced", row)

    def test_arm_h_is_refused_for_a_task_without_context(self):
        with tempfile.TemporaryDirectory() as w:
            tasks = Path(w) / "t.json"
            tasks.write_text(json.dumps({"tasks": [{"id": "T1", "prompt": "Q", "repo": w, "context": "c"}, {"id": "T2", "prompt": "Q", "repo": w}]}))
            err = io.StringIO()
            with contextlib.redirect_stderr(err), mock.patch.object(sys, "argv", ["run.py", "--tasks", str(tasks), "--arms", "A", "H",
                                                                                     "--results", str(Path(w) / "r" / "x.jsonl")]):
                with self.assertRaises(SystemExit):
                    run.main()
            self.assertIn("arm H needs a `context` in every task (missing: T2)", err.getvalue())

    def test_three_arms_rotate(self):
        runs = run.plan_runs([{"id": "T1"}], ["A", "B", "C"], 3)
        self.assertEqual("".join(r["arm"] for r in runs), "ABCBCACAB")


class Config(unittest.TestCase):
    def test_arm_t_command(self):
        with tempfile.TemporaryDirectory() as w:
            t, f, a = (run.claude_cmd(x, args("claude"), {"prompt": "q"}, w) for x in "TFA")
            mcp = json.loads(Path(t[t.index("--mcp-config") + 1]).read_text())
        self.assertEqual(t[t.index("--disallowedTools") + 1], "Grep,Glob,Bash,Agent")
        self.assertEqual(t[2], "q" + run.FORCED)  # forced suffix as F
        self.assertIn("mesh-mcp", mcp["mcpServers"])  # MeshMCP loaded as F
        self.assertNotIn("--disallowedTools", f + a)
        self.assertEqual([x for x in t if x not in ("--disallowedTools", "Grep,Glob,Bash,Agent")],
                         [x.replace("mcp-F", "mcp-T").replace("Bash,mcp__mesh-mcp", "mcp__mesh-mcp") for x in f])  # T: no Bash allowed either

    def test_the_shell_is_unrestricted_in_every_arm_but_t(self):
        self.assertEqual([run.allowed_tools(a, "unrestricted") for a in "ABCFTM"],
                         ["Bash", "Bash,mcp__mesh-mcp", "Bash,mcp__mesh-mcp", "Bash,mcp__mesh-mcp", "mcp__mesh-mcp", None])
        self.assertEqual([run.allowed_tools(a, "default") for a in "ABCFTM"], [None] * 6)
        with tempfile.TemporaryDirectory() as w:
            a, d = run.claude_cmd("A", args("claude"), {"prompt": "q"}, w), run.claude_cmd("A", args("claude", shell="default"), {"prompt": "q"}, w)
        self.assertEqual(a[a.index("--allowedTools") + 1], "Bash")
        self.assertNotIn("--allowedTools", d)

    def test_arm_m_has_no_tool_no_server_and_the_note(self):
        with tempfile.TemporaryDirectory() as w:
            m = run.claude_cmd("M", args("claude"), {"prompt": "q"}, w)
            mcp = json.loads(Path(m[m.index("--mcp-config") + 1]).read_text())
        self.assertEqual(m[m.index("--tools") + 1], "")
        self.assertEqual(mcp, {"mcpServers": {}})
        self.assertEqual(m[2], "q" + run.M_NOTE)
        self.assertNotIn("--allowedTools", m)
        self.assertNotIn("--disallowedTools", m)

    def test_arm_h_is_arm_a_plus_the_context_before_the_task(self):
        task = {"prompt": "Do X.", "context": "CHAIN: E -> H1, H2"}
        with tempfile.TemporaryDirectory() as w:
            h, a = run.claude_cmd("H", args("claude"), task, w), run.claude_cmd("A", args("claude"), task, w)
            mcp = json.loads(Path(h[h.index("--mcp-config") + 1]).read_text())
        self.assertEqual(h[2], run.HOOK_HEADER + "CHAIN: E -> H1, H2" + run.HOOK_TASK + "Do X.")
        self.assertEqual(a[2], "Do X.")  # arm A never sees the context
        self.assertEqual(mcp, {"mcpServers": {}})
        self.assertEqual(h[h.index("--allowedTools") + 1], "Bash")
        self.assertNotIn(run.FORCED, h[2])
        self.assertEqual(run.allowed_tools("H", "unrestricted"), run.allowed_tools("A", "unrestricted"))

    def test_probe_verdict(self):
        def stream(result, is_error=False):
            use = {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "u1", "name": "Bash", "input": {"command": "x"}}]}}
            res = {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "u1", "is_error": is_error, "content": result}]}}
            return "\n".join(json.dumps(e) for e in (use, res))
        self.assertTrue(run.probe_verdict(stream("92\nprobe-end"))[0])
        self.assertTrue(run.probe_verdict(stream([{"type": "text", "text": "92\nprobe-end"}]))[0])
        self.assertFalse(run.probe_verdict(stream("This command requires approval", is_error=True))[0])  # the pilot's denial
        self.assertFalse(run.probe_verdict(stream("42\nprobe-end"))[0])  # the pipe did not run
        self.assertEqual(run.probe_verdict("")[1], "no Bash call")

    def test_arm_b_gets_an_isolated_home(self):
        with tempfile.TemporaryDirectory() as w:
            path = run.mcp_config("B", args("claude"), {}, w)
            env = json.loads(path.read_text())["mcpServers"]["mesh-mcp"]["env"]
        self.assertTrue(env["HOME"].startswith(w))
        self.assertIn("MESH_AUDIT_DB", env)
        self.assertIn("MESH_SOCKET_PATH", env)

    def test_a_warm_home_is_copied_into_the_run_home(self):
        with tempfile.TemporaryDirectory() as w, tempfile.TemporaryDirectory() as warm:
            cache = Path(warm) / ".cache" / "mesh-mcp" / "workspaces" / "id"
            cache.mkdir(parents=True)
            (cache / "index-cache.db").write_text("warm")
            path = run.mcp_config("F", args("claude", warm_home=warm), {}, w)
            home = json.loads(path.read_text())["mcpServers"]["mesh-mcp"]["env"]["HOME"]
            self.assertEqual((Path(home) / ".cache" / "mesh-mcp" / "workspaces" / "id" / "index-cache.db").read_text(), "warm")
            (Path(home) / ".cache" / "mesh-mcp" / "workspaces" / "id" / "index-cache.db").write_text("changed")
            self.assertEqual((cache / "index-cache.db").read_text(), "warm")  # the original is never touched
            self.assertEqual(run.mcp_config("A", args("claude", warm_home=warm), {}, w).read_text(), '{"mcpServers": {}}')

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
        self.assertEqual(self.main(["--execute", "--max-budget-usd", "1"]), 3)

    def test_the_per_run_cap_is_six_dollars(self):
        env = {"MESH_AB_APPROVED_RUNS": "99"}
        self.assertEqual(self.main(["--execute", "--max-budget-usd", "6.01"], env), 2)  # argparse usage error
        self.assertNotEqual(self.main(["--max-budget-usd", "6"], env), 2)

    def test_probe_shell_is_a_dry_run_unless_executed(self):
        out = io.StringIO()
        old = sys.argv
        sys.argv = ["run.py", "--probe-shell"]
        try:
            with contextlib.redirect_stdout(out):
                self.assertEqual(run.main(), 0)
        finally:
            sys.argv = old
        self.assertIn("python3 -c", out.getvalue())
        self.assertIn("dry run", out.getvalue())

    def test_arm_m_is_accepted(self):
        self.assertEqual(self.main(["--arms", "M"]), 0)

    def test_unsafe_claude_arg_refused(self):
        self.assertEqual(self.main(["--claude-arg=--dangerously-skip-permissions"]), 3)


class ChildShell(unittest.TestCase):
    """The agent's shell does not depend on the operator's profile; the results file is out of its reach."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(os.path.realpath(self.tmp.name))
        self.home = self.d / "home"
        self.home.mkdir()
        # the pilot's two failures, as an operator's zsh profile would cause them
        (self.home / ".zshrc").write_text("alias cd=z\nsetopt EXTENDED_GLOB\n")
        self.repo = self.d / "ws" / "repo"
        self.repo.mkdir(parents=True)
        for c in (["init", "-q"], ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x"]):
            subprocess.run(["git", "-C", str(self.repo), *c], check=True, capture_output=True)
        self.called = self.d / "called"
        self.claude = self.d / "claude"
        self.claude.write_text(FAKE_CLAUDE.format(py=sys.executable).replace(
            "import json\n", f"import json, os\nopen({str(self.called)!r}, 'w').write(os.environ.get('CLAUDE_CODE_SHELL', 'unset'))\n", 1))
        self.claude.chmod(0o755)

    def tearDown(self):
        self.tmp.cleanup()

    def env(self):
        return run.child_env({**os.environ, "HOME": str(self.home)})

    def test_probe_passes_under_child_env_whatever_the_zsh_profile(self):
        ok, detail = run.shell_probe(self.env())
        self.assertTrue(ok, detail)
        p = subprocess.run(run.probe_cmd(self.env()["CLAUDE_CODE_SHELL"]), env=self.env(), capture_output=True, text=True)
        self.assertEqual(p.returncode, 0)
        self.assertIn("cd is a shell builtin", p.stdout)
        self.assertIn("--include=*.nomatch", p.stdout.splitlines())

    @unittest.skipUnless(shutil.which("zsh"), "no zsh")
    def test_the_same_command_under_zsh_fails(self):  # negative control: the probe can fail
        zsh = shutil.which("zsh")
        p = subprocess.run(run.probe_cmd(zsh), env={**self.env(), "CLAUDE_CODE_SHELL": zsh}, capture_output=True, text=True)
        self.assertNotEqual(p.returncode, 0)
        self.assertFalse(run.shell_probe({**self.env(), "CLAUDE_CODE_SHELL": zsh})[0])

    def test_execute_gives_the_child_a_bash_shell(self):
        row = run.execute(Execute.RUN, {"id": "T1", "prompt": "p", "repo": str(self.repo)}, args(str(self.claude)))
        self.assertEqual(row["status"], "ok")
        self.assertTrue(self.called.read_text().endswith("bash"), self.called.read_text())

    def nothing_written(self, results):
        for p in (Path(results), Path(results).with_suffix(".audit.db")):
            self.assertFalse(p.exists(), p)
        self.assertFalse(self.called.exists())

    def go(self, results, home=None, repo=None, tasks_extra=()):
        tasks = self.d / "t.json"
        tasks.write_text(json.dumps({"tasks": [{"id": "T1", "prompt": "p", "repo": str(repo or self.repo)}, *tasks_extra]}))
        old, olde = sys.argv, dict(os.environ)
        sys.argv = ["run.py", "--tasks", str(tasks), "--results", str(results), "--arms", "A", "--reps", "1", "--claude", str(self.claude),
                    "--max-budget-usd", "1", "--execute"]
        os.environ.update({"MESH_AB_APPROVED_RUNS": "9", "HOME": str(home or self.home)})
        try:
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                return run.main()
        finally:
            sys.argv = old
            os.environ.clear()
            os.environ.update(olde)

    def test_a_results_path_outside_the_parent_runs(self):  # the control of the refusals below
        out = self.d / "elsewhere"
        out.mkdir()
        self.assertEqual(self.go(out / "r.jsonl"), 0)
        self.assertTrue(self.called.exists())

    def test_results_in_the_workspace_parent_or_the_repo_are_refused(self):
        link = self.d / "link"
        link.symlink_to(self.repo.parent)  # another spelling of the same directory (/tmp vs /private/tmp on macOS)
        for results in (self.repo.parent / "r.jsonl", self.repo / "r.jsonl", link / "r.jsonl", link / "repo" / "sub" / "r.jsonl"):
            self.assertEqual(self.go(results), 3, results)
            self.nothing_written(results)
        self.assertIsNotNone(run.results_guard(self.repo.parent.parent / "ws" / "x.jsonl", [{"id": "T", "repo": str(self.repo)}]))
        (self.d / "ws2").mkdir()
        self.assertIsNone(run.results_guard(self.d / "ws2" / "x.jsonl", [{"id": "T", "repo": str(self.repo)}]))  # a sibling of the parent

    def test_every_task_repository_is_guarded(self):
        other = self.d / "other" / "repo2"
        other.mkdir(parents=True)
        self.assertEqual(self.go(self.d / "other" / "r.jsonl", tasks_extra=[{"id": "T2", "prompt": "p", "repo": str(other)}]), 3)
        self.nothing_written(self.d / "other" / "r.jsonl")

    def test_results_that_cannot_be_written_exit_3_without_a_traceback(self):
        self.assertEqual(self.go(self.repo.parent), 3)  # the parent directory itself: done_keys used to crash on it
        self.assertEqual(self.go(self.d / "nodir" / "r.jsonl"), 3)  # its directory does not exist
        (self.d / "adir").mkdir()
        self.assertEqual(self.go(self.d / "adir"), 3)  # a directory outside the parent
        self.nothing_written(self.d / "nodir" / "r.jsonl")

    def test_a_case_variant_of_the_parent_is_the_same_place(self):
        if not (self.d / "WS").exists():
            self.skipTest("case-sensitive filesystem")
        self.assertEqual(self.go(self.d / "WS" / "r.jsonl"), 3)
        self.nothing_written(self.d / "WS" / "r.jsonl")
        self.assertIsNotNone(run.results_guard(self.d / "WS" / "REPO" / "r.jsonl", [{"id": "T", "repo": str(self.repo)}]))

    def test_a_relative_bash_on_path_is_made_absolute(self):
        bindir = self.d / "bin"
        bindir.mkdir()
        (bindir / "bash").symlink_to(shutil.which("bash"))
        old = os.getcwd()
        os.chdir(bindir)
        try:
            shell = run.child_env({"PATH": ".:/nonexistent"})["CLAUDE_CODE_SHELL"]
        finally:
            os.chdir(old)
        self.assertEqual(shell, str(bindir / "bash"))

    def test_a_cd_alias_in_a_bash_startup_file_fails_the_probe(self):
        # the CLI's snapshot expands aliases, so the real child would get `z: command not found`
        out = self.d / "elsewhere"
        out.mkdir()
        for name in (".bashrc", ".bash_profile", ".profile"):
            bad = self.d / ("home" + name)
            bad.mkdir()
            (bad / name).write_text("alias cd=z\n")
            ok, detail = run.shell_probe(run.child_env({**os.environ, "HOME": str(bad)}))
            self.assertFalse(ok, (name, detail))
            self.assertEqual(self.go(out / "r.jsonl", home=bad), 3, name)
            self.nothing_written(out / "r.jsonl")

    def test_a_profile_that_breaks_the_probe_exits_3_with_nothing_spent(self):
        bad = self.d / "badhome"
        bad.mkdir()
        (bad / ".bashrc").write_text("shopt -s failglob\n")
        self.assertFalse(run.shell_probe(run.child_env({**os.environ, "HOME": str(bad)}))[0])
        out = self.d / "elsewhere"
        out.mkdir()
        self.assertEqual(self.go(out / "r.jsonl", home=bad), 3)
        self.assertFalse(self.called.exists())
        self.assertFalse((out / "r.jsonl").exists())
        (bad / ".bashrc").write_text("shopt -s nullglob\n")  # the glob vanishes, exit status 0: the literal is what is checked
        self.assertFalse(run.shell_probe(run.child_env({**os.environ, "HOME": str(bad)}))[0])


FAKE_CONTEXT = """#!{py}
import json, os, sys
dump = {{"env": dict(os.environ), "argv": sys.argv[1:], "claude_md": None}}
if os.path.exists("CLAUDE.md"):
    dump["claude_md"] = open("CLAUDE.md").read()
open({dump!r}, "w").write(json.dumps(dump))
print(json.dumps({init}))
if {cut!r}:
    sys.stdout.write({cut!r})
    sys.exit(0)
print(json.dumps({{"type": "result", "is_error": False, "num_turns": 1, "usage": {{"input_tokens": 1}}, "result": "done"}}))
"""

CLEAN_INIT = {"type": "system", "subtype": "init", "plugins": [], "slash_commands": ["compact", "run", "init"],
              "agents": ["Explore", "my-agent"], "skills": ["run", "init", "dataviz"], "mcp_servers": [{"name": "mesh-mcp", "status": "connected"}], "model": "m"}


class ChildContext(unittest.TestCase):
    """The child's context does not depend on how run.py was started: no session variables, no user layer."""

    # names a Claude Code session exports, plus the secret one; values are built here, never literal
    SESSION = {n: "v-" + n.lower() for n in (
        "CLAUDECODE", "CLAUDE_PID", "CLAUDE_EFFORT", "AI_AGENT", "TRACEPARENT", "CLAUDE_CODE_SYSTEM_PROMPT", "CLAUDE_CODE_ENTRYPOINT",
        "CLAUDE_CODE_MESSAGING_SOCKET", "CLAUDE_CODE_MESSAGING_TOKEN", "CLAUDE_CODE_EXECPATH", "CLAUDE_CODE_SESSION_ID",
        "CLAUDE_CODE_CHILD_SESSION", "CLAUDE_CODE_SESSION_ATTENDED", "CLAUDE_CODE_CHILD_NOTES_DIR")}
    KEPT = {"PATH": os.environ["PATH"], "HOME": "/h", "CLAUDE_CODE_OAUTH_TOKEN": "t-" + "oauth", "CLAUDE_CODE_USE_BEDROCK": "1",
            "CLAUDE_CODE_USE_VERTEX": "1", "CLAUDE_CODE_USE_FOUNDRY": "1", "CLAUDE_CONFIG_DIR": "/cfg", "ANTHROPIC_MODEL": "m"}

    def test_session_variables_are_dropped_and_auth_is_kept(self):
        env = run.child_env({**self.KEPT, **self.SESSION, "CLAUDE_CODE_SHELL": "/bin/zsh"})
        self.assertEqual(set(env), set(self.KEPT) | {"CLAUDE_CODE_SHELL"})
        self.assertTrue(env["CLAUDE_CODE_SHELL"].endswith("bash"))  # stripped first, then set: the operator's zsh does not survive
        self.assertEqual({k: env[k] for k in self.KEPT}, self.KEPT)

    def test_unknown_claude_code_variables_are_dropped_too(self):
        env = run.child_env({"PATH": os.environ["PATH"], "CLAUDE_CODE_SOMETHING_NEW": "1", "CLAUDE_CODE_USE_BEDROCK_X": "1", "OTHER": "1"})
        self.assertEqual(set(env), {"PATH", "OTHER", "CLAUDE_CODE_SHELL"})

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.dump = d / "dump.json"
        self.repo = d / "repo"
        self.repo.mkdir()
        for c in (["init", "-q"], ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x"]):
            subprocess.run(["git", "-C", str(self.repo), *c], check=True, capture_output=True)
        self.routing = d / "routing.md"
        self.routing.write_text("route here\n")

    def tearDown(self):
        self.tmp.cleanup()

    def fake(self, init, cut=""):
        claude = Path(self.tmp.name) / "claude"
        claude.write_text(FAKE_CONTEXT.format(py=sys.executable, dump=str(self.dump), init=repr(init), cut=cut))
        claude.chmod(0o755)
        return str(claude)

    def run_arm(self, arm, init=CLEAN_INIT, cut="", **kw):
        a = args(self.fake(init, cut), routing_file=str(self.routing), **kw)
        old = dict(os.environ)
        os.environ.update(self.SESSION)
        try:
            row = run.execute({"task": "T1", "arm": arm, "rep": 0, "order": 0}, {"id": "T1", "prompt": "p", "repo": str(self.repo)}, a)
        finally:
            os.environ.clear()
            os.environ.update(old)
        return row, json.loads(self.dump.read_text())

    def test_the_child_gets_the_stripped_environment_and_the_isolation_flags_in_every_arm(self):
        for arm in "ABC":
            row, dump = self.run_arm(arm, exclude_claude_md=["/h/.claude/**"])
            self.assertEqual(row["status"], "ok", arm)
            self.assertEqual(sorted(set(self.SESSION) & set(dump["env"])), [], arm)
            self.assertTrue(dump["env"]["CLAUDE_CODE_SHELL"].endswith("bash"), arm)
            argv = dump["argv"]
            self.assertEqual(argv[argv.index("--setting-sources") + 1], "project,local", arm)
            self.assertIn("--include-hook-events", argv)
            self.assertEqual(json.loads(argv[argv.index("--settings") + 1]), {"claudeMdExcludes": ["/h/.claude/**"]}, arm)
            self.assertEqual(dump["claude_md"], "route here\n" if arm == "C" else None, arm)  # arm C keeps its routing CLAUDE.md

    def test_a_clean_init_is_not_a_leak_and_the_rows_say_what_the_child_loaded(self):
        row, _ = self.run_arm("B")
        self.assertIs(row["operator_leak"], False)
        self.assertEqual(row["child_loaded"], {"plugins": [], "skills": ["run", "init", "dataviz"], "slash_commands": ["compact", "run", "init"],
                                               "agents": ["Explore", "my-agent"], "mcp_servers": ["mesh-mcp"], "hook_events": 0, "model": "m"})

    def test_a_plugin_a_foreign_skill_a_namespaced_command_or_a_hook_is_a_leak(self):
        plugin = dict(CLEAN_INIT, plugins=[{"name": "ponytail", "path": "/p", "source": "ponytail@ponytail"}])
        skill = dict(CLEAN_INIT, skills=["run", "graphify"])
        command = dict(CLEAN_INIT, slash_commands=["compact", "ponytail:ponytail"])
        for init in (plugin, skill, command):
            row, _ = self.run_arm("A", init)
            self.assertIs(row["operator_leak"], True, init)
        self.assertEqual(self.run_arm("A", plugin)[0]["child_loaded"]["plugins"], ["ponytail"])
        hook = "\n".join(json.dumps(e) for e in (CLEAN_INIT, {"type": "system", "subtype": "hook_started", "hook_event": "PreToolUse"}))
        loaded, leak = run.child_loaded(hook)
        self.assertEqual((leak, loaded["hook_events"]), (True, 1))

    def test_a_cut_off_last_line_does_not_null_the_leak_fields(self):
        plugin = dict(CLEAN_INIT, plugins=[{"name": "ponytail"}])
        row, _ = self.run_arm("A", plugin, cut='{"type": "assistant", "message": {"con')
        self.assertIs(row["operator_leak"], True)
        self.assertEqual(row["child_loaded"]["plugins"], ["ponytail"])
        self.assertEqual(row["status"], "error")  # the usage parse still fails: the row is an error row, but it says what was loaded

    def test_agents_are_recorded_and_never_a_leak(self):
        row, _ = self.run_arm("A", dict(CLEAN_INIT, agents=["Explore", "operator-agent"]))
        self.assertEqual(row["child_loaded"]["agents"], ["Explore", "operator-agent"])
        self.assertIs(row["operator_leak"], False)

    def test_flags_that_widen_the_context_are_refused_in_both_spellings(self):
        for flag, value in (("--setting-sources", "user,project"), ("--plugin-dir", "/p"), ("--agents", "{}"),
                            ("--append-system-prompt", "x"), ("--append-system-prompt-file", "/f"),
                            ("--system-prompt", "x"), ("--system-prompt-file", "/f"), ("--max-budget-usd", "50")):
            self.assertEqual(run.unsafe_claude_args([flag, value]), [flag], flag)
            self.assertEqual(run.unsafe_claude_args([f"{flag}={value}"]), [f"{flag}={value}"], flag)
            self.assertEqual(run.unsafe_claude_args(["--max-turns", "5", flag, value]), [flag], flag)  # not hidden behind a decoy
        for decoy in (["--max-turns", "5"], ["--model", "m"], ["--setting-sourcesx", "y"], ["--system-prompts", "y"]):
            self.assertEqual(run.unsafe_claude_args(decoy), [], decoy)  # near misses still pass

    def test_no_second_setting_sources_reaches_the_command(self):
        for extra in (["--claude-arg=--setting-sources", "--claude-arg=user"], ["--claude-arg=--setting-sources=user,project,local"]):
            tasks = Path(self.tmp.name) / "t.json"
            tasks.write_text(json.dumps({"tasks": [{"id": "T1", "prompt": "p", "repo": str(self.repo)}]}))
            sys.argv = ["run.py", "--tasks", str(tasks), "--results", str(Path(self.tmp.name) / "r.jsonl"), "--arms", "A", *extra]
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(run.main(), 3, extra)
        with tempfile.TemporaryDirectory() as w:
            cmd = run.claude_cmd("A", args("claude"), {"prompt": "p"}, w)
        self.assertEqual(cmd.count("--setting-sources"), 1)

    def test_without_an_init_event_both_fields_are_null(self):
        self.assertEqual(run.child_loaded(""), (None, None))
        self.assertEqual(run.child_loaded(json.dumps({"type": "result", "result": "x"})), (None, None))
        row, _ = self.run_arm("A", dict(CLEAN_INIT, plugins=["p"]), output_format="json")  # json output: not parsed at all
        self.assertEqual((row["child_loaded"], row["operator_leak"]), (None, None))

    def test_the_dry_run_prints_the_dropped_names_and_never_a_value(self):
        canary = "canary-" + "7f3a"
        out = io.StringIO()
        old = dict(os.environ)
        os.environ.update(self.SESSION)
        os.environ["CLAUDE_CODE_MESSAGING_TOKEN"] = canary
        tasks = Path(self.tmp.name) / "t.json"
        tasks.write_text(json.dumps({"tasks": [{"id": "T1", "prompt": "p", "repo": str(self.repo)}]}))
        sys.argv = ["run.py", "--tasks", str(tasks), "--results", str(Path(self.tmp.name) / "r.jsonl"), "--arms", "A"]
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(run.main(), 0)
        finally:
            os.environ.clear()
            os.environ.update(old)
        text = out.getvalue()
        self.assertIn("CLAUDE_CODE_MESSAGING_TOKEN", text)
        self.assertIn("CLAUDECODE", text)
        self.assertIn("setting sources: project,local", text)
        self.assertNotIn(canary, text)
        self.assertNotIn("v-claude_pid", text)


if __name__ == "__main__":
    unittest.main()
