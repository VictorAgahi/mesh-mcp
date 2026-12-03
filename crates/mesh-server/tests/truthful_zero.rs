#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T87: a zero result names what was checked and what was not, and never tells the
//! agent to stop looking ("exhaustive", "Do NOT", "verified by AST").

use mesh_core::{expand_roots, AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::sync::Arc;

const BANNED: [&str; 6] = [
    "xhaustive",
    "Do NOT",
    "do not grep",
    "no need to grep",
    "verified by AST",
    "redundant fallback",
];

fn state() -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dunce::canonicalize(dir.path()).expect("canonical");
    std::fs::create_dir_all(root.join("svc-a/src")).expect("mkdir");
    std::fs::write(root.join("svc-a/package.json"), "{\"name\": \"svc-a\"}\n").expect("write");
    std::fs::write(
        root.join("svc-a/src/lonely.ts"),
        "export class Lonely {\n  run() { return 1; }\n}\n",
    )
    .expect("write");
    let config =
        Config::load_from_str("[workspace]\nname = \"tmp\"\nroots = [\".\"]\n").expect("config");
    let roots = expand_roots(
        &config.workspace.roots,
        &root,
        &config.workspace.workspace_root,
    )
    .expect("expand roots");
    let audit = Arc::new(AuditLogger::new_in_memory().expect("audit"));
    let rescan = Arc::new(BackgroundRescanEngine::new().expect("rescan"));
    let state = Arc::new(AppState::new(config, roots, audit, rescan));
    let snapshot = mesh_server::WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        None,
        None,
    );
    state.install_snapshot(snapshot);
    (dir, state)
}

async fn call(state: &Arc<AppState>, tool: &str, args: Value) -> String {
    let res = ToolRegistry::call_tool(tool, args, state.clone())
        .await
        .expect("tool call");
    res["content"][0]["text"]
        .as_str()
        .expect("text")
        .to_string()
}

#[tokio::test]
async fn find_dependents_symbol_zero_names_its_scope_and_hints_a_grep() {
    let (_dir, state) = state();
    let out = call(&state, "find_dependents", json!({"target": "Lonely"})).await;
    assert!(
        out.contains("No dependents of symbol `Lonely` found in the 1 indexed roots"),
        "{out}"
    );
    assert!(
        out.contains(
            "symbol usages are only found through imports of the package that declares them"
        ),
        "{out}"
    );
    assert!(out.contains("grep `Lonely` to confirm."), "{out}");
}

#[tokio::test]
async fn find_dependents_unknown_target_zero_says_neither_import_nor_symbol() {
    let (_dir, state) = state();
    let out = call(&state, "find_dependents", json!({"target": "sets.New"})).await;
    assert!(
        out.contains(
            "Neither an import of `sets.New` nor a declared symbol of that name in the 1 indexed roots"
        ),
        "{out}"
    );
    assert!(out.contains("grep `sets.New` to confirm."), "{out}");
}

#[tokio::test]
async fn find_dependents_package_zero_names_the_roots_searched() {
    let (_dir, state) = state();
    let out = call(&state, "find_dependents", json!({"target": "svc-a"})).await;
    assert!(
        out.contains("No import of package `svc-a` in the 1 indexed roots"),
        "{out}"
    );
    assert!(!out.contains("grep"), "{out}");
}

#[tokio::test]
async fn no_tool_tells_the_agent_to_stop_on_a_zero_result() {
    let (_dir, state) = state();
    let queries = [
        ("find_dependents", json!({"target": "Lonely"})),
        ("find_dependents", json!({"target": "svc-a"})),
        ("find_dependents", json!({"target": "nothing.here"})),
        (
            "find_dependents",
            json!({"target": "nothing.here", "granularity": "package"}),
        ),
        ("analyze_impact", json!({"target": "no.such.event"})),
        ("analyze_impact", json!({"target": "GET /nothing"})),
        ("analyze_grpc", json!({"target": "Ghost.Method"})),
        ("smart_search", json!({"query": "NoSuchSymbolAnywhere"})),
        ("trace_flow", json!({"target": "no.such.event"})),
        ("search_docs", json!({"query": "nonexistent concept"})),
        ("visualize_mesh", json!({"event": "no.such.event"})),
        ("event_anomalies", json!({})),
        ("diff_mesh", json!({})),
    ];
    for (tool, args) in queries {
        let out = call(&state, tool, args.clone()).await;
        for banned in BANNED {
            assert!(!out.contains(banned), "{tool} {args}: says {banned}\n{out}");
        }
    }
}

#[tokio::test]
async fn search_docs_zero_names_what_was_searched() {
    let (_dir, state) = state();
    let out = call(
        &state,
        "search_docs",
        json!({"query": "nonexistent concept"}),
    )
    .await;
    assert!(
        out.contains("No section matched among the 0 indexed Markdown documentation sections."),
        "{out}"
    );
    assert!(
        out.contains("a file that is not indexed, is not seen"),
        "{out}"
    );
}

#[tokio::test]
async fn smart_search_zero_says_only_declarations_were_searched() {
    let (_dir, state) = state();
    let out = call(
        &state,
        "smart_search",
        json!({"query": "NoSuchSymbolAnywhere"}),
    )
    .await;
    assert!(
        out.contains("Only declarations are searched, not call sites, strings or comments: grep `NoSuchSymbolAnywhere` to look for usages."),
        "{out}"
    );
}

/// 9.0 T93: a hop the project declared (`[[engines.calls.dispatch]]`) is labelled `declared` with
/// its reason, counted in the footer, never `exact`, and the answer holds no banned wording.
#[tokio::test]
async fn a_declared_hop_is_labelled_and_the_answer_stays_truthful() {
    let (_dir, state) = declared_state("");
    let out = call(&state, "trace_flow", json!({"target": "handle"})).await;
    assert!(
        out.contains("[declared: handlers reach the hook registry through a local]"),
        "{out}"
    );
    assert!(
        out.contains("[declared: the registry runs every registered hook by name]"),
        "{out}"
    );
    assert!(
        out.contains("2 hop(s) through config-declared dispatch"),
        "{out}"
    );
    assert!(out.contains("produce `mail.order_closed`"), "{out}");
    // No cap hit, no ignored rule: no gap note. The fan-out hop has no call site to name.
    assert!(!out.contains("declared hops are missing"), "{out}");
    let fan_out = out
        .lines()
        .find(|l| l.contains("[declared: the registry runs every registered hook by name]"))
        .expect("fan-out hop");
    assert!(!fan_out.contains(" at "), "{fan_out}");
    let receiver = out
        .lines()
        .find(|l| l.contains("[declared: handlers reach the hook registry through a local]"))
        .expect("receiver hop");
    assert!(receiver.contains(" at "), "{receiver}");
    for line in out.lines().filter(|l| l.contains("[declared:")) {
        assert!(!line.contains("exact"), "{line}");
    }
    for banned in BANNED {
        assert!(!out.contains(banned), "says {banned}\n{out}");
    }
}

/// A rule the engine does not read leaves declared hops out: the trace says so.
#[tokio::test]
async fn an_ignored_dispatch_rule_is_a_gap_note_in_the_trace() {
    let (_dir, state) = declared_state(
        "[[engines.calls.dispatch]]\nreceiver = \"x\"\ncaller = \"Y.*\"\nto = \"Z.w\"\nreason = \"both keys\"\n",
    );
    let out = call(&state, "trace_flow", json!({"target": "handle"})).await;
    assert!(
        out.contains("1 `[[engines.calls.dispatch]]` rule(s) are not read"),
        "{out}"
    );
    assert!(out.contains("their declared hops are missing"), "{out}");
}

/// The workspace of the declared-dispatch tests, indexed; `extra` is appended to the config.
fn declared_state(extra: &str) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dunce::canonicalize(dir.path()).expect("canonical");
    let files = [
        (
            "app/api.py",
            "from fastapi import FastAPI\nfrom app.hooks.registry import get_registry\n\napp = FastAPI()\n\n\n\
             @app.post(\"/orders/close\")\ndef handle(event):\n    registry = get_registry()\n    registry.order_closed(event)\n",
        ),
        (
            "app/hooks/registry.py",
            "class HookRegistry:\n    def order_closed(self, e):\n        for h in self.hooks:\n            getattr(h, \"order_closed\")(e)\n\n\ndef get_registry():\n    return HookRegistry()\n",
        ),
        ("app/hooks/base.py", "class BaseHook:\n    def order_closed(self, e):\n        pass\n"),
        (
            "app/hooks/mail.py",
            "from confluent_kafka import Producer\nfrom app.hooks.base import BaseHook\n\n\nclass MailHook(BaseHook):\n    def __init__(self):\n        self._producer = Producer({\"bootstrap.servers\": \"localhost:9092\"})\n\n    def order_closed(self, e):\n        self._producer.produce(\"mail.order_closed\", value=e)\n",
        ),
    ];
    for (rel, text) in files {
        let path = root.join(rel);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, text).expect("write");
    }
    let config = Config::load_from_str(
        &(String::from(
            "[workspace]\nname = \"tmp\"\nroots = [\".\"]\n\
         [[engines.calls.dispatch]]\nreceiver = \"registry\"\nto = \"HookRegistry.{callee}\"\n\
         reason = \"handlers reach the hook registry through a local\"\n\
         [[engines.calls.dispatch]]\ncaller = \"HookRegistry.*\"\nto = \"BaseHook+.{caller}\"\n\
         reason = \"the registry runs every registered hook by name\"\n",
        ) + extra),
    )
    .expect("config");
    let roots = expand_roots(
        &config.workspace.roots,
        &root,
        &config.workspace.workspace_root,
    )
    .expect("expand roots");
    let audit = Arc::new(AuditLogger::new_in_memory().expect("audit"));
    let rescan = Arc::new(BackgroundRescanEngine::new().expect("rescan"));
    let state = Arc::new(AppState::new(config, roots, audit, rescan));
    let snapshot = mesh_server::WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        None,
        None,
    );
    state.install_snapshot(snapshot);
    (dir, state)
}
