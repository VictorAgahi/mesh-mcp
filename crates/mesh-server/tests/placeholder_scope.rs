#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! A `${key}` topic of a site resolves against the site's own application configuration
//! (backlog 3, vision rule 1), through the whole stack (index, graph, tools).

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

fn listener(class: &str) -> String {
    format!(
        "package p;\nimport org.springframework.kafka.annotation.KafkaListener;\n\
         public class {class} {{\n    @KafkaListener(topics = \"${{app.topic}}\")\n    \
         public void on(String m) {{}}\n}}\n"
    )
}

fn apps(root: &Path) {
    write(root, "svc-a/src/main/java/p/A.java", &listener("A"));
    write(root, "svc-b/src/main/java/p/B.java", &listener("B"));
    write(
        root,
        "svc-a/src/main/resources/application.yml",
        "app:\n  topic: alpha-orders\n",
    );
    write(
        root,
        "svc-b/src/main/resources/application.properties",
        "app.topic=beta-orders\n",
    );
}

#[tokio::test]
async fn a_placeholder_resolves_to_the_value_of_its_own_application() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    apps(&root);
    let state = state_for(&root);
    for tool in ["analyze_impact", "trace_flow"] {
        let a = text(&state, tool, json!({"target": "alpha-orders"})).await;
        assert!(a.contains("svc-a/src/main/java/p/A.java:4"), "{tool}: {a}");
        assert!(
            !a.contains("B.java"),
            "{tool}: another application's site: {a}"
        );
        let b = text(&state, tool, json!({"target": "beta-orders"})).await;
        assert!(b.contains("svc-b/src/main/java/p/B.java:4"), "{tool}: {b}");
        assert!(
            !b.contains("A.java"),
            "{tool}: another application's site: {b}"
        );
        // Resolved from its own configuration alone: exact, not a weak link.
        assert!(
            !a.contains("[heuristic]") && !b.contains("[heuristic]"),
            "{tool}"
        );
        assert!(
            !a.contains("| heuristic |") && !b.contains("| heuristic |"),
            "{tool}"
        );
    }
}

#[tokio::test]
async fn a_site_no_application_owns_stays_ambiguous_not_attributed() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    apps(&root);
    // Equally far from both applications' configuration.
    write(&root, "common/src/main/java/p/C.java", &listener("C"));
    let state = state_for(&root);
    for target in ["alpha-orders", "beta-orders"] {
        let out = text(&state, "analyze_impact", json!({"target": target})).await;
        let row = out
            .lines()
            .find(|l| l.starts_with("| ") && l.contains("C.java:4") && l.contains("consumer"));
        let row = row.unwrap_or_else(|| panic!("{target}: no C.java row: {out}"));
        assert!(row.contains("heuristic"), "{target}: {row}");
    }
}
