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

/// A workspace of `files` (relative path, text) under `config` (the whole TOML), indexed.
fn workspace_state(files: &[(&str, &str)], config: &str) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dunce::canonicalize(dir.path()).expect("canonical");
    for (rel, text) in files {
        let path = root.join(rel);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, text).expect("write");
    }
    let config = Config::load_from_str(config).expect("config");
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

const BASE_CONFIG: &str = "[workspace]\nname = \"tmp\"\nroots = [\".\"]\n";

/// A job runs through `BaseAction.run`, which no parser knows as an entry; `close_order`
/// publishes `order.closed`. `Unrelated` and `ArchiveOrder` are decoys.
const ACTION_FILES: &[(&str, &str)] = &[
    (
        "app/service.py",
        "from confluent_kafka import Producer\n\nproducer = Producer({\"bootstrap.servers\": \"localhost:9092\"})\n\n\ndef close_order(order):\n    producer.produce(\"order.closed\", value=order)\n",
    ),
    (
        "app/actions/base.py",
        "class BaseAction:\n    def run(self, order):\n        pass\n",
    ),
    (
        "app/actions/close.py",
        "from app.actions.base import BaseAction\nfrom app.service import close_order\n\n\nclass CloseOrder(BaseAction):\n    def run(self, order):\n        close_order(order)\n\n\nclass ArchiveOrder(BaseAction):\n    def run(self, order):\n        return order\n\n\nclass Unrelated:\n    def run(self, order):\n        close_order(order)\n",
    ),
];

const ACTION_RULE: &str = "[[engines.calls.mark]]\nrole = \"entry\"\nlabel = \"action\"\nreason = \"jobs run through BaseAction.run\"\nextends = \"BaseAction\"\nmethod = \"run\"\ndisplay = \"{owner}\"\n";

/// A declared callable is the project's claim: no line that carries a declared mark says `exact`.
fn assert_declared_is_not_exact(out: &str) {
    let mut seen = 0;
    for line in out.lines() {
        if line.contains("[declared entry:") || line.contains("[declared sink:") {
            seen += 1;
            assert!(!line.contains("[exact]"), "{line}");
        }
    }
    assert!(seen > 0, "no declared line\n{out}");
}

/// 9.0 T94: a callable the project declares an entry starts a chain, and the answer says so.
#[tokio::test]
async fn a_declared_entry_is_listed_with_its_label_and_only_when_declared() {
    let (_dir, state) = workspace_state(ACTION_FILES, &format!("{BASE_CONFIG}{ACTION_RULE}"));
    let out = call(
        &state,
        "trace_flow",
        json!({"target": "order.closed", "direction": "reverse"}),
    )
    .await;
    let line = out
        .lines()
        .find(|l| l.contains("`CloseOrder`"))
        .unwrap_or_else(|| panic!("no declared entry\n{out}"));
    assert!(line.contains("[declared entry: action]"), "{line}");
    assert_declared_is_not_exact(&out);
    assert!(line.contains(", declared]"), "{line}");
    assert!(out.contains("Chain starts here"), "{out}");
    // The decoys: a class outside the base, and a subclass that reaches no publish.
    assert!(!out.contains("Unrelated"), "{out}");
    assert!(!out.contains("ArchiveOrder"), "{out}");
    for banned in BANNED {
        assert!(!out.contains(banned), "says {banned}\n{out}");
    }
    // The display name is a trace_flow target.
    let fwd = call(&state, "trace_flow", json!({"target": "CloseOrder"})).await;
    assert!(fwd.contains("[declared entry: action]"), "{fwd}");
    assert_declared_is_not_exact(&fwd);
    assert!(fwd.contains("produce `order.closed`"), "{fwd}");
}

/// Negative control: the same code without the rule has no entry.
#[tokio::test]
async fn without_a_mark_rule_the_same_code_has_no_declared_entry() {
    let (_dir, state) = workspace_state(ACTION_FILES, BASE_CONFIG);
    let out = call(
        &state,
        "trace_flow",
        json!({"target": "order.closed", "direction": "reverse"}),
    )
    .await;
    assert!(!out.contains("CloseOrder"), "{out}");
    assert!(!out.contains("declared entry"), "{out}");
}

const STEP_FILES: &[(&str, &str)] = &[
    ("svc/package.json", "{\"name\": \"svc\"}\n"),
    (
        "svc/jobs/worker.ts",
        "import { Controller } from '@nestjs/common';\nimport { EventPattern } from '@nestjs/microservices';\nimport { CloseStep } from './steps/close-step';\nimport { AuditLog } from './other/audit';\n\n@Controller()\nexport class OrderWorker {\n  constructor(private readonly step: CloseStep, private readonly audit: AuditLog) {}\n\n  @EventPattern('order.close_requested')\n  async process(data: any) {\n    await this.step.execute(data);\n    await this.audit.execute(data);\n  }\n}\n",
    ),
    (
        "svc/jobs/steps/close-step.ts",
        "import { Injectable } from '@nestjs/common';\n\n@Injectable()\nexport class CloseStep {\n  async execute(data: any) {\n    return data;\n  }\n}\n",
    ),
    (
        "svc/jobs/other/audit.ts",
        "import { Injectable } from '@nestjs/common';\n\n@Injectable()\nexport class AuditLog {\n  async execute(data: any) {\n    return data;\n  }\n}\n",
    ),
];

const STEP_RULE: &str = "[[engines.calls.mark]]\nrole = \"sink\"\nlabel = \"step\"\nreason = \"a workflow step is the effect\"\npath = \"jobs/steps/**\"\nmethod = \"execute\"\n";

/// An effect that publishes nothing is kept when declared, and listed as a declared sink.
#[tokio::test]
async fn a_declared_sink_is_listed_forward_from_its_worker_and_only_when_declared() {
    let (_dir, state) = workspace_state(STEP_FILES, &format!("{BASE_CONFIG}{STEP_RULE}"));
    let out = call(
        &state,
        "trace_flow",
        json!({"target": "order.close_requested"}),
    )
    .await;
    let line = out
        .lines()
        .find(|l| l.contains("`CloseStep.execute`"))
        .unwrap_or_else(|| panic!("no declared sink\n{out}"));
    assert!(line.contains("[declared sink: step]"), "{line}");
    assert_declared_is_not_exact(&out);
    // The same method name under another directory is not selected.
    assert!(!out.contains("AuditLog.execute"), "{out}");
    for banned in BANNED {
        assert!(!out.contains(banned), "says {banned}\n{out}");
    }
    let (_dir, state) = workspace_state(STEP_FILES, BASE_CONFIG);
    let out = call(
        &state,
        "trace_flow",
        json!({"target": "order.close_requested"}),
    )
    .await;
    assert!(!out.contains("CloseStep.execute"), "{out}");
    assert!(!out.contains("declared sink"), "{out}");
}

/// A mark rule the engine does not read leaves entries and sinks out: the trace says so.
#[tokio::test]
async fn an_ignored_mark_rule_is_a_gap_note_in_the_trace() {
    let bad = "[[engines.calls.mark]]\nrole = \"sink\"\nlabel = \"x\"\nreason = \"no selector\"\n";
    let (_dir, state) = workspace_state(STEP_FILES, &format!("{BASE_CONFIG}{STEP_RULE}{bad}"));
    let out = call(
        &state,
        "trace_flow",
        json!({"target": "order.close_requested"}),
    )
    .await;
    assert!(
        out.contains("1 `[[engines.calls.mark]]` rule(s) are not read"),
        "{out}"
    );
    assert!(out.contains("their entries and sinks are missing"), "{out}");
    assert!(out.contains("[declared sink: step]"), "{out}");
}

/// 9.0 T96: the places view (default for a long reverse trace, or asked for) keeps the labels of the
/// hops, says what it is, and holds no banned wording.
#[tokio::test]
async fn the_places_view_keeps_the_labels_and_stays_truthful() {
    let mut close = String::from(
        "from app.actions.base import BaseAction\nfrom app.service import close_order\n\n\n",
    );
    for i in 0..40 {
        close.push_str(&format!(
            "class CloseOrderNumber{i:02}(BaseAction):\n    def run(self, order):\n        close_order(order)\n\n\n"
        ));
    }
    let files: Vec<(&str, &str)> = vec![
        ACTION_FILES[0],
        ACTION_FILES[1],
        ("app/actions/close.py", &close),
    ];
    let (_dir, state) = workspace_state(&files, &format!("{BASE_CONFIG}{ACTION_RULE}"));
    let args = json!({"target": "order.closed", "direction": "reverse", "fan_out": 50});
    let default = call(&state, "trace_flow", args.clone()).await;
    let mut asked = args.clone();
    asked["view"] = json!("places");
    assert_eq!(default, call(&state, "trace_flow", asked).await);
    assert!(
        default.contains("*Deduplicated view of 40 hops: each place is listed once"),
        "{default}"
    );
    assert!(default.contains("`view: \"hops\"`"), "{default}");
    let line = default
        .lines()
        .find(|l| l.contains("`CloseOrderNumber00`"))
        .unwrap_or_else(|| panic!("no declared entry\n{default}"));
    assert!(line.contains("[declared entry: action]"), "{line}");
    assert!(line.contains(" [declared] - hop 1 (offset 0)"), "{line}");
    assert_declared_is_not_exact(&default);
    assert!(!default.contains("Unrelated"), "{default}");
    for banned in BANNED {
        assert!(!default.contains(banned), "says {banned}\n{default}");
    }
    // The hops of the same trace say the same about the declared entry.
    let mut hops = args;
    hops["view"] = json!("hops");
    let by_hop = call(&state, "trace_flow", hops).await;
    assert!(by_hop.contains("[declared entry: action]"), "{by_hop}");
    assert!(!by_hop.contains("Deduplicated view"), "{by_hop}");
}

/// 9.0 T96: a hop through a config-declared dispatch rule is a labelled place, counted in the footer.
#[tokio::test]
async fn a_declared_dispatch_place_is_labelled_and_counted() {
    let (_dir, state) = declared_state("");
    let out = call(
        &state,
        "trace_flow",
        json!({"target": "handle", "view": "places"}),
    )
    .await;
    assert!(
        out.contains("[declared: handlers reach the hook registry through a local]"),
        "{out}"
    );
    assert!(
        out.contains("[declared: the registry runs every registered hook by name]"),
        "{out}"
    );
    assert!(
        out.contains("2 place(s) reached through config-declared dispatch"),
        "{out}"
    );
    for line in out.lines().filter(|l| l.contains("[declared:")) {
        assert!(!line.contains("exact"), "{line}");
    }
    for banned in BANNED {
        assert!(!out.contains(banned), "says {banned}\n{out}");
    }
}

/// 9.0 T97: a declared dispatch target that publishes nothing is a labelled leaf, in the hop view
/// and in the places view, and the label does not claim it does nothing.
#[tokio::test]
async fn a_declared_target_that_publishes_nothing_is_a_labelled_leaf_in_both_views() {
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
            "from app.hooks.base import BaseHook\n\n\nclass MailHook(BaseHook):\n    def order_closed(self, e):\n        return e\n",
        ),
    ];
    let config = "[workspace]\nname = \"tmp\"\nroots = [\".\"]\n\
         [[engines.calls.dispatch]]\nreceiver = \"registry\"\nto = \"HookRegistry.{callee}\"\n\
         reason = \"handlers reach the hook registry through a local\"\n\
         [[engines.calls.dispatch]]\ncaller = \"HookRegistry.*\"\nto = \"BaseHook+.{caller}\"\n\
         reason = \"the registry runs every registered hook by name\"\n";
    let (_dir, state) = workspace_state(&files, config);
    let label = "[declared sink: the registry runs every registered hook by name, publishes nothing statically resolved]";
    for view in ["hops", "places"] {
        let out = call(
            &state,
            "trace_flow",
            json!({"target": "handle", "view": view}),
        )
        .await;
        let line = out
            .lines()
            .find(|l| l.contains("MailHook.order_closed"))
            .unwrap_or_else(|| panic!("{view}: no declared leaf\n{out}"));
        assert!(line.contains(label), "{view}: {line}\n{out}");
        assert!(!line.contains("exact"), "{view}: {line}");
        // The intermediate registry step is an ordinary declared hop, not a leaf.
        assert!(
            !out.lines()
                .any(|l| l.contains("HookRegistry.order_closed") && l.contains("declared sink")),
            "{view}\n{out}"
        );
    }
    // Control: without the rules the same code declares and keeps nothing.
    let (_dir, state) = workspace_state(&files, "[workspace]\nname = \"tmp\"\nroots = [\".\"]\n");
    let out = call(&state, "trace_flow", json!({"target": "handle"})).await;
    assert!(!out.contains("MailHook.order_closed"), "{out}");
}
