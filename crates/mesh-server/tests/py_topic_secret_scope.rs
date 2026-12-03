#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! A random value held by a credential-named Python constant or local that ends in a topic word
//! (`SECRET_KEY_STREAM`) reaches no graph node and no tool answer (commandment 5), while a real
//! topic of the same shape (`PASSWORD_RESET_TOPIC`) does.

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

async fn text(state: &Arc<AppState>, tool: &str, args: Value) -> String {
    match ToolRegistry::call_tool(tool, args, state.clone()).await {
        Ok(v) => common::plain(v["content"][0]["text"].as_str().unwrap_or("")),
        Err(e) => format!("{e:?}"),
    }
}

/// Everything an agent or a graph consumer can read.
async fn everything(state: &Arc<AppState>, targets: &[&str]) -> String {
    let snap = state.snapshot();
    let mut out = format!(
        "{:?}\n{:?}\n{:?}\n",
        snap.contract_graph.all_nodes().collect::<Vec<_>>(),
        snap.contract_graph.all_edges(),
        snap.config_values
    );
    drop(snap);
    out += &text(state, "visualize_mesh", json!({})).await;
    out += &text(state, "visualize_mesh", json!({"format": "mermaid"})).await;
    for t in targets {
        out += &text(state, "analyze_impact", json!({"target": t, "depth": 3})).await;
        out += &text(state, "trace_flow", json!({"target": t})).await;
        out += &text(state, "smart_search", json!({"query": t})).await;
        out += &text(state, "find_dependents", json!({"target": t})).await;
    }
    out
}

#[tokio::test]
async fn a_random_value_in_a_credential_named_topic_constant_is_never_shown() {
    let letters40 = ["qZkWvXrTbN", "mLpHsDjFgC", "yAeUoIxBnM", "wQtRzPlKjV"].concat();
    let mixed24 = ["aBcDeFgHiJ", "kLmNoPqRsT", "uVwX"].concat();
    let base62 = ["q9ZkWv3XrT", "bNm7LpHsDj", "Fg1CyAe5Uo", "Ix8BnMw2Qt"].concat();
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    let code = format!(
        "from confluent_kafka import Producer\n\
         SECRET_KEY_STREAM = '{letters40}'\n\
         PASSWORD_RESET_TOPIC = 'password-reset'\n\
         def a(q):\n    q.send(SECRET_KEY_STREAM, b'v')\n\
         def b(q):\n    secret_stream = '{mixed24}'\n    q.send(secret_stream, b'v')\n\
         def c(q):\n    secret_channel = '{base62}'\n    q.send(secret_channel, b'v')\n\
         def d(q):\n    q.send(PASSWORD_RESET_TOPIC, b'v')\n"
    );
    write(&root, "svc/w.py", &code);
    let state = state_for(&root);
    // The canaries are not query targets: a tool echoes its target.
    let all = everything(&state, &["password-reset", "SECRET_KEY_STREAM"]).await;
    for canary in [&letters40, &mixed24, &base62] {
        assert!(!all.contains(canary.as_str()), "canary leaked: {canary}");
    }
    assert!(all.contains("password-reset"), "{all}");
}
