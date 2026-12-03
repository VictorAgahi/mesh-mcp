#!/usr/bin/env python3
"""Headless agent A/B runner (protocol: docs/pilot-scorecard.md).

Runs a frozen task list through `claude -p` in two to five arms and appends one JSON
line per run to a results file:
  A = without MeshMCP (empty MCP config, --strict-mcp-config)
  B = with MeshMCP    (`mesh-mcp run --standalone`, isolated audit DB)
  C = B plus the project routing text, written as the repository's CLAUDE.md for that
      run only (--routing-file: the section `mesh-mcp init --write-ide-config` installs)
  F = B with FORCED appended to the prompt: the tool is named, so F against A measures what MeshMCP
      is worth once used, apart from whether an agent chooses it
  T = F with the search tools removed from the child (--disallowedTools Grep,Glob,Bash,Agent; Read and Write stay): the agent
      cannot fall back to grep, so T against A measures what the tool alone gives, and T's rows say whether it can be used
  H = A plus the context a coding hook would inject: the task's `context` field (the verbatim output of one MeshMCP call, generated
      beforehand, tasks-change) is put before the task text. No MeshMCP server is loaded, the shell is as in A: H against A measures
      what the context alone gives
  M = memorisation control: no tool at all (--tools ""), no MCP server, the answer comes from the model's memory. The runner
      writes the final message to ANSWER.txt so the task's success_cmd scores it like any arm. A task whose M row scores
      F1 >= 0.5 is dropped (protocol, tasks-eda-big README). A valid M row has tool_calls == 0.

The shell (Amendment 2.3 of the decisive test, --shell): `unrestricted` (default) allows every Bash command in arms A, B, C and F
(`--allowedTools Bash`, compound commands and programs included) and, with it, the mesh-mcp tools in arms B, C, F and T; arm T keeps
Bash disallowed. `default` adds nothing (the pilot's behaviour: acceptEdits denied compound commands and running programs).

SAFETY: this spends real money. The default is a dry run that only prints the
plan. A real run needs --execute AND the environment variable
MESH_AB_APPROVED_RUNS=<N> with N >= the number of runs still to execute.
Nothing in this script calls `claude` before both are satisfied.

usage:
    run.py --tasks tasks.json --results out.jsonl [--arms A B] [--reps 3]
           [--mesh-binary PATH --mesh-config PATH] [--model ID]
           [--max-budget-usd X] [--timeout S] [--reset-worktree]
           [--retry-errors] [--claude-arg ARG ...] [--routing-file PATH]
           [--exclude-claude-md PATH ...] [--execute]
    run.py --probe-shell --claude claude --execute --max-budget-usd 0.05     (one paid turn, ~0.02-0.05 USD, see probe_verdict)
    run.py --selftest

The child's shell: every `claude` call gets CLAUDE_CODE_SHELL=<bash> (see child_env); --execute first runs a shell probe
and checks that --results is outside every task repository and its parent; either failing exits 3 with nothing spent.
The child's context: child_env drops the operator's session variables, claude_cmd passes --setting-sources project,local,
and every row records what the child loaded (`child_loaded`, `operator_leak`).

Tasks file (JSON, or the YAML subset of score_events.py; single-line prompts):
    {"tasks": [{"id": "T1", "prompt": "...", "repo": "/abs/path",
                "commit": "<sha, optional>", "success_cmd": "<shell, optional>",
                "mesh_config": "<optional, overrides --mesh-config>",
                "context": "<text arm H puts before the prompt, required by arm H>"}]}
`success_cmd` runs in `repo` after the run; exit 0 = success. Without it
`success` is null (judge by blind review, see the protocol).
Multi-repository task: `"repos": {"child-dir": "<commit>", ...}` makes `repo` a workspace, a directory whose
children are separate git repositories. The agent runs in the workspace (ANSWER.txt, the arm C CLAUDE.md and
`success_cmd` live there, `outside_paths` is relative to it); every child is reset and checked at its own commit
(`commit` is ignored); anything else in the workspace root is stray (files are removed by --reset-worktree,
except a CLAUDE.md, which is refused; stray directories too). Without `mesh_config`, arms B, C, F and T index every child as a root.

Order: the arms rotate across repetitions per task (two arms: A,B then B,A: ABBA;
three: A,B,C then B,C,A then C,A,B; any count the same way).
Resumable: a (task, arm, rep) already in the results file is skipped; rows
with status != ok are re-run only with --retry-errors.
Tool calls come from the stream-json transcript (--output-format stream-json,
the default here); with --output-format json only `num_turns` is available and
tool call counts are null. A run needs a clean working tree at the recorded
commit; --reset-worktree runs `git reset --hard <commit> && git clean -fd` in
the task repo before each run (destructive: use on a throwaway clone).
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "golden"))
import score_events as se  # noqa: E402  (parse_yaml only)

MESH_TOOL_PREFIX = "mcp__mesh-mcp__"
MAX_BUDGET_CAP_USD = 6.0  # Amendment 2.2: no run may be allowed more than this
SUCCESS_TIMEOUT_S = 600
SETTING_SOURCES = "project,local"  # no user layer: ~/.claude settings, hooks, plugins, skills, CLAUDE.md stay out of every arm
# Session variables a Claude Code session exports to its shells; the child must not inherit them. Every other
# CLAUDE_CODE_* variable goes too, except the auth/provider/TLS names below (dropping one changes who bills the run).
SESSION_VARS = ("CLAUDECODE", "CLAUDE_PID", "CLAUDE_EFFORT", "AI_AGENT", "TRACEPARENT")
KEEP_CLAUDE_CODE = frozenset(f"CLAUDE_CODE_{n}" for n in (
    "OAUTH_TOKEN", "OAUTH_REFRESH_TOKEN", "OAUTH_SCOPES", "OAUTH_CLIENT_ID", "USE_GATEWAY", "GATEWAY_TOKEN",
    "USE_BEDROCK", "USE_VERTEX", "USE_FOUNDRY", "USE_MANTLE", "USE_ANTHROPIC_AWS", "USE_ANTHROPIC_GOOGLE_CLOUD",
    "SKIP_BEDROCK_AUTH", "SKIP_VERTEX_AUTH", "SKIP_FOUNDRY_AUTH", "SKIP_MANTLE_AUTH", "SKIP_ANTHROPIC_AWS_AUTH",
    "SKIP_ANTHROPIC_GOOGLE_CLOUD_AUTH", "CERT_STORE", "CLIENT_CERT", "CLIENT_KEY", "CLIENT_KEY_PASSPHRASE"))
# The 15 skills a child of CLI 2.1.334 listed in all six pilot transcripts (skill_listing attachment, project/local sources only).
BUILTIN_SKILLS_CLI = "2.1.334"
BUILTIN_SKILLS = frozenset((
    "dataviz", "update-config", "keybindings-help", "code-review", "simplify", "fewer-permission-prompts", "claude-approvals",
    "loop", "schedule", "claude-api", "workflow-authoring", "run", "plugin-authoring", "init", "security-review"))


def load_tasks(path):
    text = Path(path).read_text()
    data = json.loads(text) if str(path).endswith(".json") else se.parse_yaml(text)
    tasks = data["tasks"] if isinstance(data, dict) else data
    for t in tasks:
        for k in ("id", "prompt", "repo"):
            if not t.get(k):
                raise SystemExit(f"error: task {t.get('id', '?')} lacks '{k}'")
        repos = t.get("repos")
        if repos is not None and not (isinstance(repos, dict) and repos and all(
                n and "/" not in n and n not in (".", "..") for n in repos)):
            raise SystemExit(f"error: task {t['id']}: 'repos' must map child directory names to commits")
    if len({t["id"] for t in tasks}) != len(tasks):
        raise SystemExit("error: duplicate task ids")
    return tasks


def plan_runs(tasks, arms, reps):
    runs = []
    for t in tasks:
        for r in range(reps):
            shift = r % len(arms)
            order = arms[shift:] + arms[:shift]
            for pos, arm in enumerate(order):
                runs.append({"task": t["id"], "arm": arm, "rep": r, "order": pos})
    return runs


def done_keys(results_path, retry_errors):
    keys = set()
    if Path(results_path).exists():
        for line in Path(results_path).read_text().splitlines():
            if line.strip():
                row = json.loads(line)
                if row.get("status") == "ok" or not retry_errors:
                    keys.add((row["task"], row["arm"], row["rep"]))
    return keys


def mesh_config_path(task, args, workdir):
    """The mesh config of arms B, C, F and T: the task's own, else for a workspace one that indexes every child repo."""
    if task.get("mesh_config") or not task.get("repos"):
        return Path(task.get("mesh_config") or args.mesh_config).resolve()
    roots = ", ".join(json.dumps(str(Path(task["repo"]).resolve() / n)) for n in sorted(task["repos"]))
    path = Path(workdir) / "mesh-mcp.toml"
    path.write_text(f'[workspace]\nname = {json.dumps(Path(task["repo"]).name)}\nversion = "1.0.0"\nroots = [{roots}]\n\n'
                    "[engines.contracts]\nenabled = true\n")
    return path


def mcp_config(arm, args, task, workdir):
    if arm in ("A", "M", "H"):
        cfg = {"mcpServers": {}}
    else:
        # A per-run HOME keeps the run away from the user's ~/.cache/mesh-mcp index cache and meshd.
        home = Path(workdir) / "home"
        home.mkdir(exist_ok=True)
        warm = getattr(args, "warm_home", None)
        if warm:  # a pre-warmed index cache (`mesh-mcp ... graph` once under a scratch HOME), copied so no run can change it
            shutil.copytree(Path(warm) / ".cache" / "mesh-mcp", home / ".cache" / "mesh-mcp", dirs_exist_ok=True)
        env = {"HOME": str(home), "MESH_AUDIT_DB": str(Path(args.results).resolve().with_suffix(".audit.db")),
               "MESH_SOCKET_PATH": str(Path(workdir) / "mesh.sock")}
        cfg = {"mcpServers": {"mesh-mcp": {
            "command": str(Path(args.mesh_binary).resolve()),
            "args": ["--config", str(mesh_config_path(task, args, workdir)), "run", "--standalone"],
            "env": env}}}
    path = Path(workdir) / f"mcp-{arm}.json"
    path.write_text(json.dumps(cfg))
    return path


M_NOTE = (" This session has no tools and no files: ignore the instruction about creating a file and write the answer lines, "
          "nothing else, as your final message.")
MESH_ALLOWED = "mcp__mesh-mcp"  # an MCP tool needs a permission in headless mode: the pilot had to pass it by hand


def allowed_tools(arm, shell):
    """The --allowedTools value of an arm, or None. `unrestricted` shell: Bash for A, B, C, F, H (not T: Bash is disallowed there) and
    the mesh-mcp tools wherever the server is loaded. Arm M has no tool at all."""
    if shell != "unrestricted" or arm == "M":
        return None
    return ",".join(([] if arm == "T" else ["Bash"]) + ([] if arm in ("A", "H") else [MESH_ALLOWED]))


TOOL_ARM_DISALLOWED = ("Grep", "Glob", "Bash", "Agent")  # arm T: no search, no shell, no subagent (it would bring them back); Read opens a row's file, Write makes ANSWER.txt
FORCED = (" Use the MeshMCP tools (the mcp__mesh-mcp__* tools) to answer this question, then check what matters with"
          " your usual tools.")


HOOK_HEADER = ("Context from the code index, generated automatically before this task (the output of one query on the event "
               "this task is about):\n\n")
HOOK_TASK = "\n\nTask:\n"


def prompt_for(arm, task):
    """The `claude -p` prompt of one arm: F and T append FORCED, M appends M_NOTE, H prepends the task's context."""
    text = task["prompt"] + (FORCED if arm in ("F", "T") else M_NOTE if arm == "M" else "")
    return HOOK_HEADER + task["context"] + HOOK_TASK + text if arm == "H" else text


def claude_cmd(arm, args, task, workdir):
    cmd = [args.claude, "-p", prompt_for(arm, task), "--output-format", args.output_format,
           "--mcp-config", str(mcp_config(arm, args, task, workdir)), "--strict-mcp-config",
           "--permission-mode", args.permission_mode]
    cmd += ["--setting-sources", SETTING_SOURCES]
    if args.output_format == "stream-json":
        cmd += ["--verbose", "--include-hook-events"]  # without it only SessionStart/Setup hooks are reported
    if arm == "T":
        cmd += ["--disallowedTools", ",".join(TOOL_ARM_DISALLOWED)]
    if arm == "M":
        cmd += ["--tools", ""]
    allowed = allowed_tools(arm, getattr(args, "shell", "unrestricted"))
    if allowed:
        cmd += ["--allowedTools", allowed]
    if args.model:
        cmd += ["--model", args.model]
    if args.max_budget_usd is not None:
        cmd += ["--max-budget-usd", str(args.max_budget_usd)]
    if args.exclude_claude_md:
        # Built here, with this one key: a free --settings could widen permissions.
        cmd += ["--settings", json.dumps({"claudeMdExcludes": args.exclude_claude_md})]
    return cmd + list(args.claude_arg or [])


def parse_output(stdout):
    """(result event dict, tool_use names). Accepts one JSON object or ndjson events."""
    stdout = stdout.strip()
    events = []
    try:
        obj = json.loads(stdout)
        events = obj if isinstance(obj, list) else [obj]
    except json.JSONDecodeError:
        events = [json.loads(l) for l in stdout.splitlines() if l.strip().startswith("{")]
    result = next((e for e in reversed(events) if e.get("type") == "result"), {})
    tools = [b.get("name", "") for e in events if e.get("type") == "assistant"
             for b in (e.get("message", {}).get("content") or []) if isinstance(b, dict) and b.get("type") == "tool_use"]
    return result, tools, any(e.get("type") == "assistant" for e in events)


OUTSIDE = re.compile(r"(?:/Users|/home|/private|/tmp|/var|/etc|~|\$HOME|\$\{HOME\})(?:/[\w.\-]+)+|(?<![\w.])\.\./[\w.\-/]*"
                     # names of the harness's own files: a relative walk (`cd ..` repeated) is not a path, but reading the
                     # checker or the second pass needs one of these names
                     r"|\b(?:tasks(?:-[\w]+)?\.json|tasks-eda-big[\w.\-/]*|tasks-change[\w.\-/]*|tasks-k8s[\w.\-/]*|second-pass[\w.\-/]*|scout-[\w.\-/]*|eda\.toml|k8s\.toml)")


def outside_paths(stdout, repo, children=()):
    """Paths in tool inputs that leave the task repository: an agent with a shell can read the checker. A
    heuristic (a variable or a glob can hide a path): an empty list is not a proof. In a workspace (`children`
    named) `../Sibling` is read from inside a child repository, so it stays in the workspace."""
    roots = {str(Path(repo)), os.path.realpath(repo)}
    found = set()
    for line in stdout.splitlines():
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("type") != "assistant":
            continue
        for block in (event.get("message", {}).get("content") or []):
            if isinstance(block, dict) and block.get("type") == "tool_use":
                for path in OUTSIDE.findall(json.dumps(block.get("input"))):
                    if children and path.startswith("../") and path[3:].split("/")[0] in {"", *children}:
                        continue
                    if not any(path == r or path.startswith(r + "/") for r in roots):
                        found.add(path)
    return sorted(found)


def child_loaded(stdout):
    """({plugins, skills, slash_commands, agents, mcp_servers, hook_events, model}, operator_leak) from the stream-json
    `system`/`init` event, or (None, None) when there is none (json output, a timeout before init). A leak is any plugin, any
    skill outside BUILTIN_SKILLS, any plugin-namespaced command (`a:b`; the built-in command names are not known) or any hook
    event. `agents` is recorded, never counted (no built-in list). The user CLAUDE.md, `model` and `effortLevel` are not in the
    init event: operator_leak cannot see them, the guarantee there is `--setting-sources project,local` itself."""
    init, hooks = None, 0
    for line in stdout.splitlines():
        if not line.startswith("{"):
            continue
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if e.get("type") == "system" and e.get("subtype") == "init" and init is None:
            init = e
        elif e.get("type") == "system" and str(e.get("subtype", "")).startswith("hook_"):
            hooks += 1
    if init is None:
        return None, None
    name = lambda x: str(x.get("name", "")) if isinstance(x, dict) else str(x)  # noqa: E731
    loaded = {"plugins": [name(p) for p in init.get("plugins") or []], "skills": [name(x) for x in init.get("skills") or []],
              "slash_commands": [name(x) for x in init.get("slash_commands") or []],
              "agents": [name(x) for x in init.get("agents") or []],
              "mcp_servers": [name(x) for x in init.get("mcp_servers") or []], "hook_events": hooks, "model": init.get("model")}
    leak = bool(loaded["plugins"] or hooks or any(x not in BUILTIN_SKILLS for x in loaded["skills"])
                or any(":" in x for x in loaded["slash_commands"]))
    return loaded, leak


def row_from(run, result, tools, have_transcript):
    u = result.get("usage") or {}
    return {
        **run, "status": "ok" if result and not result.get("is_error") else "error",
        "input_tokens": u.get("input_tokens"), "output_tokens": u.get("output_tokens"),
        "cache_read_tokens": u.get("cache_read_input_tokens"), "cache_write_tokens": u.get("cache_creation_input_tokens"),
        "tool_calls": len(tools) if have_transcript else None,
        "mesh_tool_calls": sum(t.startswith(MESH_TOOL_PREFIX) for t in tools) if have_transcript else None,
        "num_turns": result.get("num_turns"), "duration_api_ms": result.get("duration_api_ms"),
        "cost_usd": result.get("total_cost_usd"), "session_id": result.get("session_id"),
        "result_excerpt": str(result.get("result", ""))[:500],
    }


def git(repo, *a):
    return subprocess.run(["git", "-C", str(repo), *a], capture_output=True, text=True, timeout=60, check=True)


def prepare_one(repo, commit, reset):
    if commit and reset:
        git(repo, "reset", "--hard", commit)
        git(repo, "clean", "-fdq")
    if git(repo, "status", "--porcelain").stdout.strip():
        raise RuntimeError(f"{repo} has a dirty working tree (clean it or pass --reset-worktree)")
    head = git(repo, "rev-parse", "HEAD").stdout.strip()
    if commit and not head.startswith(commit):
        raise RuntimeError(f"{repo} is at {head[:12]}, task wants {commit}")
    return head


def prepare_repo(task, reset):
    """HEAD of the task repository, or {child: HEAD} for a workspace."""
    if not task.get("repos"):
        return prepare_one(task["repo"], task.get("commit"), reset)
    ws = Path(task["repo"])
    for p in ws.iterdir():  # the workspace root is not a repository: a stale ANSWER.txt would pass the next run
        if p.name in task["repos"] or p.name == "CLAUDE.md" or not reset:
            continue
        if p.is_dir() and not p.is_symlink():  # a symlink is unlinked, never followed
            shutil.rmtree(p)
        else:
            p.unlink()
    stray = sorted(p.name for p in ws.iterdir() if p.name not in task["repos"])
    if stray:
        raise RuntimeError(f"{ws} has entries that are not repositories: {stray} (clean it or pass --reset-worktree)")
    return {name: prepare_one(ws / name, commit, reset) for name, commit in task["repos"].items()}


def child_env(base=None):
    """The environment of every `claude` call: the operator's own minus its Claude Code session variables, plus
    CLAUDE_CODE_SHELL=<bash>. The session variables (SESSION_VARS and every CLAUDE_CODE_* outside KEEP_CLAUDE_CODE) are
    stripped first, then CLAUDE_CODE_SHELL is set: the CLI keeps that path when it contains bash or zsh and is executable
    (else SHELL), so the agent's Bash tool never runs under the operator's zsh profile (`alias cd=z`, NOMATCH). Raises
    OSError when no bash is on PATH."""
    env = {k: v for k, v in (os.environ if base is None else base).items()
           if k not in SESSION_VARS and (not k.startswith("CLAUDE_CODE_") or k in KEEP_CLAUDE_CODE)}
    bash = shutil.which("bash", path=env.get("PATH"))
    if not bash:
        raise OSError("no bash on PATH")
    env["CLAUDE_CODE_SHELL"] = os.path.abspath(bash)  # which() can return ./bash for PATH=.:/bin
    return env


def probe_cmd(shell):
    """Modelled on the CLI's start (2.1.334, read from its binary): `<shell> -c -l`, source ~/.<bash|zsh>rc, with aliases
    expanded (its snapshot sets expand_aliases; a plain non-interactive `type cd` would not report an alias); then the two
    things that broke the pilot. A model of it, not the CLI itself."""
    rc = "zsh" if "zsh" in os.path.basename(shell) else "bash"
    return [shell, "-l", "-c", f'source "$HOME/.{rc}rc" 2>/dev/null; shopt -s expand_aliases; type cd; echo --include=*.nomatch']


def shell_probe(env):
    """(ok, detail): in the child's shell `cd` is the builtin and an unmatched glob reaches the command unchanged."""
    shell = env.get("CLAUDE_CODE_SHELL", "")
    try:
        p = subprocess.run(probe_cmd(shell), env=env, capture_output=True, text=True, timeout=30,
                           stdin=subprocess.DEVNULL, cwd=tempfile.gettempdir())
    except (subprocess.SubprocessError, OSError) as e:
        return False, f"{shell or 'no shell'}: {type(e).__name__}"
    lines = p.stdout.splitlines()
    ok = p.returncode == 0 and any("cd is a shell builtin" in l for l in lines) and "--include=*.nomatch" in lines
    return ok, f"{shell}: " + ("ok" if ok else f"exit {p.returncode}, stdout {p.stdout.strip()[:120]!r}, stderr {p.stderr.strip()[:120]!r}")


def results_guard(results, tasks):
    """Refusal text when `results` cannot be used safely, else None: it sits in a task repository or in its parent (the
    agent can list a sibling file), its directory is missing, or it is a directory. The path and each existing ancestor are
    compared to the guarded directories with samefile, so /tmp vs /private/tmp, symlinks and a case-insensitive filesystem
    (`WS` vs `ws`) are one place."""
    res = Path(os.path.realpath(results))
    for t in tasks:
        repo = Path(os.path.realpath(t["repo"]))
        for root in (repo, repo.parent):
            for p in (res, *res.parents):
                try:
                    if p.exists() and root.exists() and os.path.samefile(p, root):
                        return f"--results {res} is inside {root} (task {t['id']}): the agent under test can list it"
                except OSError:
                    pass
    if not res.parent.is_dir() or res.is_dir():
        return f"--results {res}: its directory does not exist or it is a directory"
    return None


def verdict_detail(stdout):
    """The JSON object a success_cmd prints (tasks.py check: ok, precision, recall, f1, missing, extra), lists capped
    at 50 items; None when stdout is not a JSON object."""
    try:
        v = json.loads(stdout)
    except ValueError:
        return None
    if not isinstance(v, dict):
        return None
    return {k: x[:50] if isinstance(x, list) else x for k, x in v.items()}


def _text(x):
    return x.decode("utf-8", "replace") if isinstance(x, bytes) else (x or "")


def execute(run, task, args):
    """One run; always returns a row. A paid run's row is never lost: failures after
    the `claude` call (success_cmd, parsing) are recorded in `error`, and a row that
    carries usage keeps status ok so a rerun does not pay twice."""
    t0 = time.monotonic()
    row = dict(run, status="error", success=None, child_loaded=None, operator_leak=None, model=args.model, ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    if run["arm"] in ("F", "T"):
        row["forced"] = FORCED  # a reworded sentence must not mix with older F rows unseen
    if run["arm"] == "T":
        row["disallowed_tools"] = list(TOOL_ARM_DISALLOWED)
    if run["arm"] == "H":
        row["context_chars"] = len(task.get("context") or "")
        if not row["context_chars"]:
            row["error"] = "arm H: the task has no `context`"  # nothing was spent
            row["wall_s"] = round(time.monotonic() - t0, 2)
            return row
    try:
        row["commit"] = prepare_repo(task, args.reset_worktree)
    except (subprocess.SubprocessError, OSError, RuntimeError) as e:
        row["error"] = f"prepare_repo: {type(e).__name__}: {e}"[:300]  # nothing was spent
        row["wall_s"] = round(time.monotonic() - t0, 2)
        return row
    routing = None
    if run["arm"] == "C":
        routing = Path(task["repo"]) / "CLAUDE.md"
        try:
            with open(routing, "x") as out:  # never overwrites the repository's own file
                out.write(Path(args.routing_file).read_text())
        except OSError as e:
            row["error"] = f"routing file: {type(e).__name__}: {e}"[:300]  # nothing was spent
            row["wall_s"] = round(time.monotonic() - t0, 2)
            return row
    with tempfile.TemporaryDirectory(prefix="ab-") as workdir:
        try:
            p = subprocess.run(claude_cmd(run["arm"], args, task, workdir), cwd=task["repo"], capture_output=True,
                               text=True, timeout=args.timeout, stdin=subprocess.DEVNULL, env=child_env())
            if args.output_format == "stream-json":  # first: tolerant of a cut-off last line, which parse_output is not
                row["child_loaded"], row["operator_leak"] = child_loaded(p.stdout)
            result, tools, have = parse_output(p.stdout)
            row.update(row_from(run, result, tools, have))
            if run["arm"] == "M":  # the model answers in its final message: it becomes the ANSWER.txt the checker reads
                row["no_tools_ok"] = have and not tools
                if row["status"] == "ok":
                    Path(task["repo"], "ANSWER.txt").write_text(str(result.get("result", "")).rstrip() + "\n")
            row["outside_paths"] = outside_paths(p.stdout, task["repo"], task.get("repos") or ())
            if p.returncode != 0 and row["status"] == "ok":
                row["status"] = "error"
        except subprocess.TimeoutExpired as e:
            row["status"] = "timeout"
            if args.output_format == "stream-json":
                row["child_loaded"], row["operator_leak"] = child_loaded(_text(e.stdout))
            try:  # keep whatever usage the partial transcript carries
                row.update(row_from(run, *parse_output(_text(e.stdout))), status="timeout")
            except (ValueError, OSError):
                pass
        except (ValueError, OSError, subprocess.SubprocessError) as e:
            row["error"] = f"claude run: {type(e).__name__}: {e}"[:300]
        finally:
            # Removed here, not left to `git clean`: an ignored CLAUDE.md would reach the next arm.
            if routing:
                routing.unlink(missing_ok=True)
    if task.get("success_cmd") and row["status"] == "ok":
        try:
            p = subprocess.run(task["success_cmd"], shell=True, cwd=task["repo"], capture_output=True, text=True,
                               timeout=SUCCESS_TIMEOUT_S, stdin=subprocess.DEVNULL)
            row["success"] = p.returncode == 0
            row["verdict"] = verdict_detail(p.stdout)
        except (subprocess.SubprocessError, OSError) as e:
            row["error"] = f"success_cmd: {type(e).__name__}"  # usage kept, status stays ok
    row["wall_s"] = round(time.monotonic() - t0, 2)
    return row


UNSAFE_ENV = "MESH_AB_ALLOW_UNSAFE_CLAUDE_ARGS"
SAFE_MODES = ("default", "plan")
# Flags that widen the child's context past what claude_cmd built: --setting-sources is built in, a later copy would win.
WIDENING = ("--setting-sources", "--plugin-dir", "--agents", "--append-system-prompt", "--append-system-prompt-file",
            "--system-prompt", "--system-prompt-file", "--max-budget-usd")  # the cap is run.py's (MESH_AB_ALLOW_UNSAFE_CLAUDE_ARGS=1 lifts it)


def unsafe_claude_args(argv):
    """Permission-bypassing flags in a passthrough argument list (empty when safe)."""
    bad, a = [], list(argv or [])
    for i, x in enumerate(a):
        flag, _, val = x.partition("=")
        if flag in ("--dangerously-skip-permissions", "--allow-dangerously-skip-permissions", "--settings") + WIDENING:  # settings can set permissions.defaultMode
            bad.append(x)
        elif flag == "--permission-mode":
            if (val or (a[i + 1] if i + 1 < len(a) else "")) not in SAFE_MODES:
                bad.append(x)
        elif flag in ("--allowedTools", "--allowed-tools"):
            vals = [val] if val else []
            vals += [y for y in a[i + 1:] if not y.startswith("--")] if not val else []
            if any("Bash" in v for v in vals):
                bad.append(x)
    return bad


PROBE_PROMPT = ("Run exactly this one shell command with your Bash tool, then reply with the single word DONE: "
                "python3 -c 'print(6*7)' | tr 4 9 && echo probe-end")
PROBE_MARKER = "92"  # `python3 -c` prints 42, the pipe turns it into 92: both a program and a pipe ran


def probe_verdict(stdout):
    """(ok, detail) from a stream-json transcript of PROBE_PROMPT: a Bash call happened, its result is not an error and holds
    the marker (python3 ran, the pipe ran, `&&` ran). A permission denial comes back as an is_error tool_result."""
    uses, results = {}, {}
    for line in stdout.splitlines():
        if not line.startswith("{"):
            continue
        try:
            e = json.loads(line)
        except ValueError:
            continue
        for b in (e.get("message", {}).get("content") or []) if isinstance(e.get("message"), dict) else []:
            if not isinstance(b, dict):
                continue
            if b.get("type") == "tool_use" and b.get("name") == "Bash":
                uses[b.get("id")] = b.get("input")
            elif b.get("type") == "tool_result":
                c = b.get("content")
                results[b.get("tool_use_id")] = (bool(b.get("is_error")), c if isinstance(c, str) else json.dumps(c))
    if not uses:
        return False, "no Bash call"
    for uid in uses:
        err, text = results.get(uid, (True, "no result"))
        if not err and PROBE_MARKER in text and "probe-end" in text:
            return True, "python3, a pipe and && ran"
        return False, f"Bash result is_error={err}: {text[:160]!r}"
    return False, "no Bash result"


def probe_shell(args):
    """One paid turn (about 0.02 to 0.05 USD on a small model) that proves the child's shell is unrestricted with the flags the
    real run will use (arm A). Nothing is spent without --execute, --max-budget-usd and MESH_AB_APPROVED_RUNS >= 1."""
    with tempfile.TemporaryDirectory(prefix="ab-") as w:
        cmd = claude_cmd("A", args, {"prompt": PROBE_PROMPT}, w)
        print("probe command: " + " ".join(repr(c) if " " in c else c for c in cmd))
        if not args.execute:
            print("dry run: nothing executed (pass --execute --max-budget-usd 0.05 and MESH_AB_APPROVED_RUNS=1)")
            return 0
        if args.max_budget_usd is None or not os.environ.get("MESH_AB_APPROVED_RUNS", "").isdigit() or int(os.environ["MESH_AB_APPROVED_RUNS"]) < 1:
            print("refused: --execute needs --max-budget-usd and MESH_AB_APPROVED_RUNS >= 1", file=sys.stderr)
            return 3
        p = subprocess.run(cmd, cwd=w, capture_output=True, text=True, timeout=args.timeout, stdin=subprocess.DEVNULL, env=child_env())
        ok, detail = probe_verdict(p.stdout)
        result, tools, _ = parse_output(p.stdout)
        print(json.dumps({"ok": ok, "detail": detail, "cost_usd": result.get("total_cost_usd"), "tools": tools}))
        return 0 if ok else 1


def selftest():
    ndjson = "\n".join(json.dumps(e) for e in [
        {"type": "assistant", "message": {"content": [{"type": "tool_use", "name": "Read"}, {"type": "tool_use", "name": MESH_TOOL_PREFIX + "analyze_impact"}]}},
        {"type": "result", "is_error": False, "num_turns": 3, "total_cost_usd": 0.5, "duration_api_ms": 10,
         "usage": {"input_tokens": 1, "output_tokens": 2, "cache_read_input_tokens": 3, "cache_creation_input_tokens": 4}, "result": "ok"}])
    r = row_from({"task": "T1", "arm": "B", "rep": 0}, *parse_output(ndjson))
    assert (r["status"], r["tool_calls"], r["mesh_tool_calls"], r["cache_write_tokens"], r["cost_usd"]) == ("ok", 2, 1, 4, 0.5), r
    runs = plan_runs([{"id": "T1"}, {"id": "T2"}], ["A", "B"], 3)
    assert len(runs) == 12 and [x["arm"] for x in runs[:4]] == ["A", "B", "B", "A"]
    assert unsafe_claude_args(["--dangerously-skip-permissions"]) and unsafe_claude_args(["--permission-mode", "bypassPermissions"])
    assert unsafe_claude_args(["--allowedTools", "Read", "Bash(git:*)"]) and unsafe_claude_args(["--permission-mode=acceptEdits"])
    assert unsafe_claude_args(["--settings", "x.json"]) and unsafe_claude_args(["--settings=x.json"])
    assert not unsafe_claude_args(["--permission-mode", "plan", "--allowedTools", "Read", "--max-turns", "5"])
    assert child_env({"PATH": os.environ["PATH"]})["CLAUDE_CODE_SHELL"].endswith("bash")
    assert "CLAUDECODE" not in child_env({"PATH": os.environ["PATH"], "CLAUDECODE": "1", "CLAUDE_CODE_SESSION_ID": "x"})
    init = json.dumps({"type": "system", "subtype": "init", "skills": ["init", "ponytail:ponytail"], "plugins": []})
    assert child_loaded(init)[1] is True and child_loaded(init.replace("ponytail:ponytail", "run"))[1] is False and child_loaded("")[0] is None
    with tempfile.TemporaryDirectory() as d:
        (Path(d) / "ws" / "repo").mkdir(parents=True)
        (Path(d) / "other").mkdir()
        task = [{"id": "T", "repo": str(Path(d) / "ws" / "repo")}]
        assert results_guard(str(Path(d) / "ws" / "r.jsonl"), task) and not results_guard(str(Path(d) / "other" / "r.jsonl"), task)
    print("selftest ok")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tasks")
    ap.add_argument("--results", default="ab-results.jsonl")
    ap.add_argument("--arms", nargs="+", default=["A", "B"], choices=["A", "B", "C", "F", "T", "M", "H"])
    ap.add_argument("--shell", choices=["unrestricted", "default"], default="unrestricted",
                    help="unrestricted: Bash fully allowed in arms A, B, C, F (Amendment 2.3); default: the pilot's permissions")
    ap.add_argument("--probe-shell", action="store_true",
                    help="one cheap paid turn that proves a child runs python3 -c and a pipe (needs --execute --max-budget-usd)")
    ap.add_argument("--routing-file", help="text of arm C's CLAUDE.md")
    ap.add_argument("--exclude-claude-md", action="append", metavar="PATH",
                    help="an instruction file kept out of every arm (claudeMdExcludes), e.g. the operator's own")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--mesh-binary")
    ap.add_argument("--mesh-config")
    ap.add_argument("--warm-home", help="a scratch HOME whose .cache/mesh-mcp holds the pre-warmed index (tasks-k8s/README.md); "
                    "copied into each arm B/C/F/T run's own HOME, so those runs start warm instead of cold")
    ap.add_argument("--model")
    ap.add_argument("--claude", default="claude")
    ap.add_argument("--output-format", choices=["stream-json", "json"], default="stream-json")
    ap.add_argument("--permission-mode", default="acceptEdits", choices=["default", "acceptEdits", "plan"])
    ap.add_argument("--max-budget-usd", type=float)
    ap.add_argument("--timeout", type=float, default=900)
    ap.add_argument("--reset-worktree", action="store_true")
    ap.add_argument("--retry-errors", action="store_true")
    ap.add_argument("--claude-arg", action="append")
    ap.add_argument("--execute", action="store_true", help="really run (default: dry run)")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()

    if args.selftest:
        return selftest()
    if args.max_budget_usd is not None and args.max_budget_usd > MAX_BUDGET_CAP_USD:
        ap.error(f"--max-budget-usd {args.max_budget_usd} is above the {MAX_BUDGET_CAP_USD} USD per-run cap (Amendment 2.2)")
    if args.probe_shell:
        return probe_shell(args)
    if not args.tasks:
        ap.error("--tasks is required")
    if "H" in args.arms:
        missing = [t["id"] for t in load_tasks(args.tasks) if not t.get("context")]
        if missing:
            ap.error(f"arm H needs a `context` in every task (missing: {', '.join(missing)})")
    if set(args.arms) & {"B", "C", "F", "T"} and not (args.mesh_binary and args.mesh_config):
        ap.error("arms B, C, F and T need --mesh-binary and --mesh-config")
    if "C" in args.arms and not (args.routing_file and Path(args.routing_file).is_file()):
        ap.error("arm C needs --routing-file")

    if args.max_budget_usd is not None and args.max_budget_usd <= 0:
        ap.error("--max-budget-usd must be > 0")
    unsafe = unsafe_claude_args(args.claude_arg)
    if unsafe and os.environ.get(UNSAFE_ENV) != "1":
        print(f"refused: permission-bypassing --claude-arg {unsafe} (set {UNSAFE_ENV}=1 to allow)", file=sys.stderr)
        return 3
    tasks = {t["id"]: t for t in load_tasks(args.tasks)}
    planned = plan_runs(list(tasks.values()), args.arms, args.reps)
    refusal = results_guard(args.results, tasks.values())  # before done_keys: a directory as --results would crash it
    done = set() if refusal else done_keys(args.results, args.retry_errors)
    todo = [r for r in planned if (r["task"], r["arm"], r["rep"]) not in done]

    print(f"plan: {len(tasks)} tasks x {len(args.arms)} arms x {args.reps} reps = {len(planned)} runs; "
          f"{len(planned) - len(todo)} already in {args.results}; {len(todo)} to execute")
    if args.max_budget_usd is not None:
        print(f"upper bound: {len(todo)} x ${args.max_budget_usd} = ${len(todo) * args.max_budget_usd:.2f}")
    for r in todo[:12]:
        print(f"  {r['task']} arm {r['arm']} rep {r['rep']}")
    if len(todo) > 12:
        print(f"  ... {len(todo) - 12} more")
    if todo:
        with tempfile.TemporaryDirectory(prefix="ab-") as w:
            print("example command (arm of the first run): " + " ".join(
                repr(c) if " " in c else c for c in claude_cmd(todo[0]["arm"], args, tasks[todo[0]["task"]], w)))
    env = {}
    try:
        env = child_env()
        probe_ok, probe_detail = shell_probe(env)
    except OSError as e:
        probe_ok, probe_detail = False, str(e)
    print(f"results path: {os.path.realpath(args.results)} ({'ok' if not refusal else 'REFUSED: ' + refusal})")
    print(f"shell probe: {'ok' if probe_ok else 'FAILED'} ({probe_detail})")
    if env:
        dropped = sorted(k for k in os.environ if k not in env)
        print(f"child environment: {len(dropped)} operator variables dropped (names only): {', '.join(dropped) or 'none'}; "
              f"setting sources: {SETTING_SOURCES}")
    if not args.execute:
        print("dry run: nothing executed (pass --execute and set MESH_AB_APPROVED_RUNS to run)")
        return 0
    if args.max_budget_usd is None:
        print("refused: --execute requires --max-budget-usd > 0", file=sys.stderr)
        return 3
    approved = os.environ.get("MESH_AB_APPROVED_RUNS", "")
    if not approved.isdigit() or int(approved) < len(todo):
        print(f"refused: set MESH_AB_APPROVED_RUNS=<N> with N >= {len(todo)} (got {approved or 'unset'})", file=sys.stderr)
        return 3
    if refusal or not probe_ok:
        print(f"refused: {refusal or 'shell probe failed (see README: the child shell)'}", file=sys.stderr)
        return 3
    with open(args.results, "a") as out:
        for i, run in enumerate(todo, 1):
            row = execute(run, tasks[run["task"]], args)
            out.write(json.dumps(row) + "\n")
            out.flush()
            print(f"[{i}/{len(todo)}] {run['task']} {run['arm']} rep {run['rep']}: {row['status']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
