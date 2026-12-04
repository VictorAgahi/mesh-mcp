#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! A Python site reading `CFG["section"]["key"]` resolves against the `[section] key = value`
//! of the INI file of its own application, through the whole stack.

mod common;

use mesh_core::{AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

fn write(root: &Path, rel: &str, text: &str) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, text).unwrap();
}

fn state_for(root: &Path) -> Arc<AppState> {
    let cfg =
        Config::load_from_str("[workspace]\nname = \"t\"\nversion = \"0\"\nroots = [\".\"]\n")
            .expect("config");
    let audit = Arc::new(AuditLogger::new_in_memory().expect("audit"));
    let rescan = Arc::new(BackgroundRescanEngine::new().expect("rescan"));
    let state = Arc::new(AppState::new(cfg, vec![root.to_path_buf()], audit, rescan));
    let snap = mesh_server::WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        None,
        None,
    );
    state.install_snapshot(snap);
    state
}

async fn text(state: &Arc<AppState>, args: Value) -> String {
    match ToolRegistry::call_tool("analyze_impact", args, state.clone()).await {
        Ok(v) => common::plain(v["content"][0]["text"].as_str().unwrap_or("")),
        Err(e) => format!("{e:?}"),
    }
}

const WORKER: &str = "from confluent_kafka import Producer, Consumer\n\
CFG = load_config(path)\n\
OUT = CFG['topics']['out_name']\n\
IN = [CFG['topics']['in_name']]\n\
def send():\n\
\x20   Producer({}).produce(OUT, b'x')\n\
def listen():\n\
\x20   Consumer({}).subscribe(IN)\n";

#[tokio::test]
async fn an_ini_key_resolves_a_python_topic_and_a_foreign_ini_does_not() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "app/worker.py", WORKER);
    write(
        &root,
        "app/config/svc.ini",
        "[topics]\nout_name = orders-out\nin_name = orders-in\n; out_name = commented\n",
    );
    // Another application's file with the same keys: it must not own `app/worker.py`.
    write(
        &root,
        "other/config/svc.ini",
        "[topics]\nout_name = other-out\n",
    );
    let state = state_for(&root);
    let out = text(&state, json!({"target": "orders-out"})).await;
    // The producer is at the `produce` call (line 6), no longer at the function's def (5).
    assert!(out.contains("app/worker.py:6"), "{out}");
    let inn = text(&state, json!({"target": "orders-in"})).await;
    assert!(inn.contains("app/worker.py:7"), "{inn}");
    let other = text(&state, json!({"target": "other-out"})).await;
    assert!(!other.contains("worker.py"), "{other}");
}

#[tokio::test]
async fn an_unresolved_ini_key_stays_a_visible_placeholder() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "app/worker.py", WORKER);
    let state = state_for(&root);
    let out = text(&state, json!({"target": "${topics.out_name}"})).await;
    assert!(out.contains("app/worker.py:6"), "{out}");
}

const CAMEL_WORKER: &str = "from confluent_kafka import Producer\n\
CFG = load_config(path)\n\
OUT = CFG['topics']['outTopic']\n\
def send():\n\
\x20   Producer({}).produce(OUT, b'x')\n";

#[tokio::test]
async fn a_camel_case_yaml_key_resolves_a_python_topic_and_a_differently_cased_section_does_not() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "app/worker.py", CAMEL_WORKER);
    write(
        &root,
        "app/config/application.yml",
        "topics:\n  outTopic: orders-camel\n  inTopic: orders-decoy\n",
    );
    // Same option under another section case: `configparser` sections are case-sensitive.
    write(
        &root,
        "app/config/other.yml",
        "Topics:\n  outTopic: wrong-section\n",
    );
    let state = state_for(&root);
    let out = text(&state, json!({"target": "orders-camel"})).await;
    assert!(out.contains("app/worker.py:5"), "{out}");
    let decoy = text(&state, json!({"target": "orders-decoy"})).await;
    assert!(!decoy.contains("worker.py"), "{decoy}");
    let wrong = text(&state, json!({"target": "wrong-section"})).await;
    assert!(!wrong.contains("worker.py"), "{wrong}");
}
