#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Topic names are joined lower case but shown as their sites wrote them (backlog 77): one test
//! over every tool that prints a topic, with a decoy where two spellings disagree and a masking
//! canary.

use mesh_core::{expand_roots, AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::sync::Arc;

const PUB: &str = "import { connect } from 'nats';
export async function np() {
  const nc = await connect({ servers: 'x' });
  nc.publish('Kitchen.Accepted', '1');
  nc.publish('Kitchen.Done', '1');
  nc.publish('Orders.Placed', '1');
  nc.publish('Mixed.Case', '1');
  nc.publish('{SECRET}.Accepted', '1');
}
";

const SUB: &str = "import { connect } from 'nats';
export async function ns() {
  const nc = await connect({ servers: 'x' });
  nc.subscribe('Kitchen.Accepted');
  nc.subscribe('Kitchen.*');
  nc.subscribe('mixed.case');
  nc.subscribe('{SECRET}.*');
}
";

fn workspace(secret: &str) -> (tempfile::TempDir, Arc<AppState>) {
    workspace_of(&[
        ("pub/main.ts", PUB.replace("{SECRET}", secret)),
        ("sub/main.ts", SUB.replace("{SECRET}", secret)),
    ])
}

fn workspace_of(files: &[(&str, String)]) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("mesh-mcp.toml"),
        "[workspace]\nname = \"t\"\nversion = \"1.0.0\"\nroots = [\".\"]\n\n[engines.contracts]\nenabled = true\n",
    )
    .expect("config");
    for (name, body) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        std::fs::write(path, body).expect("file");
    }
    let root = dunce::canonicalize(dir.path()).expect("canonicalize");
    let config = Config::load_from_file(&root.join("mesh-mcp.toml")).expect("config");
    let roots = expand_roots(
        &config.workspace.roots,
        &root,
        &config.workspace.workspace_root,
    )
    .expect("roots");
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
    assert_eq!(res["isError"], json!(false), "{res}");
    res["content"][0]["text"]
        .as_str()
        .expect("text")
        .to_string()
}

/// Every tool that prints a topic shows `Kitchen.Accepted` as written. Targets are typed in a
/// third spelling (`KITCHEN.ACCEPTED`), so any lower case `kitchen.accepted` is the engine's key
/// leaking into the output.
#[tokio::test]
async fn every_tool_shows_the_topic_as_its_sites_wrote_it() {
    let (_dir, state) = workspace("Plain");
    let impact = call(
        &state,
        "analyze_impact",
        json!({ "target": "KITCHEN.ACCEPTED" }),
    )
    .await;
    assert!(
        impact.contains("| topic | `Kitchen.Accepted` |"),
        "{impact}"
    );
    assert!(impact.contains("`nats:Kitchen.Accepted`"), "{impact}");
    assert!(!impact.contains("kitchen.accepted"), "{impact}");

    let wild = call(&state, "analyze_impact", json!({ "target": "KITCHEN.*" })).await;
    assert!(wild.contains("`wildcard Kitchen.Accepted`"), "{wild}");
    assert!(wild.contains("`wildcard Kitchen.Done`"), "{wild}");
    // The prose note quotes `kitchen.*` as an example: only the table rows are checked.
    for row in wild.lines().filter(|l| l.starts_with("| ")) {
        assert!(!row.contains("kitchen."), "{row}");
    }

    for direction in ["forward", "reverse"] {
        let trace = call(
            &state,
            "trace_flow",
            json!({ "target": "KITCHEN.ACCEPTED", "direction": direction }),
        )
        .await;
        assert!(trace.contains("`Kitchen.Accepted` at "), "{trace}");
        assert!(!trace.contains("`kitchen.accepted` at"), "{trace}");
    }

    let mesh = call(&state, "visualize_mesh", json!({})).await;
    assert!(mesh.contains("Kitchen.Accepted<br/>"), "{mesh}");
    assert!(mesh.contains("Kitchen.*<br/>"), "{mesh}");
    assert!(!mesh.contains("kitchen."), "{mesh}");
    let event = call(
        &state,
        "visualize_mesh",
        json!({ "event": "KITCHEN.ACCEPTED" }),
    )
    .await;
    assert!(event.contains("nats:Kitchen.Accepted"), "{event}");
    assert!(!event.contains("nats:kitchen"), "{event}");
    let ambiguous = call(&state, "visualize_mesh", json!({ "event": "kitchen" })).await;
    assert!(
        ambiguous.contains("| `Kitchen.Done` | nats |"),
        "{ambiguous}"
    );
    assert!(!ambiguous.contains("`kitchen."), "{ambiguous}");

    let anomalies = call(&state, "event_anomalies", json!({})).await;
    assert!(anomalies.contains("`Orders.Placed` [nats]"), "{anomalies}");
    assert!(!anomalies.contains("`orders.placed`"), "{anomalies}");
}

/// Decoy: `Mixed.Case` is published and `mixed.case` consumed, so they join (one channel) but no
/// spelling is the site's alone: the key is shown, as before.
#[tokio::test]
async fn two_spellings_of_one_topic_show_the_lower_case_key() {
    let (_dir, state) = workspace("Plain");
    let impact = call(&state, "analyze_impact", json!({ "target": "MIXED.CASE" })).await;
    assert!(impact.contains("| topic | `mixed.case` |"), "{impact}");
    assert!(impact.contains("| producer |"), "{impact}");
    assert!(impact.contains("| consumer |"), "{impact}");
    assert!(!impact.contains("`Mixed.Case`"), "{impact}");
    let trace = call(&state, "trace_flow", json!({ "target": "MIXED.CASE" })).await;
    assert!(trace.contains("`mixed.case` at "), "{trace}");
    assert!(!trace.contains("`Mixed.Case` at"), "{trace}");
}

/// The spelling a `Via` cell shows goes through the same gate as the key it replaces: a
/// credential-shaped wildcard, written in mixed case, is the redaction marker and never printed.
#[tokio::test]
async fn a_credential_shaped_via_key_is_masked_in_every_spelling() {
    let marker = "[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]";
    for secret in [
        format!("{}_{}", "Api_Key", "ZQ7731"),
        format!("{}_{}", "api_key", "zq7731"),
    ] {
        let (_dir, state) = workspace(&secret);
        let text = call(
            &state,
            "analyze_impact",
            json!({ "target": format!("{secret}.Accepted") }),
        )
        .await;
        let vias: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("| consumer |"))
            .filter_map(|l| l.trim_end().trim_end_matches('|').rsplit(" | ").next())
            .collect();
        assert_eq!(vias.len(), 1, "{text}");
        assert!(!vias[0].to_lowercase().contains("zq7731"), "{}", vias[0]);
        assert!(vias[0].starts_with("`wildcard "), "{}", vias[0]);
        assert!(vias[0].contains(marker), "{}", vias[0]);
    }
}

/// A topic a configuration file names (`${key}` resolved through `application.properties`) is
/// shown as the file wrote the value, not lower case (the `PIZZA_STATUS` of the field report).
#[tokio::test]
async fn a_topic_resolved_from_configuration_keeps_the_case_of_its_value() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("mesh-mcp.toml"),
        "[workspace]\nname = \"t\"\nversion = \"1.0.0\"\nroots = [\".\"]\n\n[engines.contracts]\nenabled = true\n",
    )
    .expect("config");
    std::fs::write(
        dir.path().join("application.properties"),
        "app.status.topic=PIZZA_STATUS\n",
    )
    .expect("props");
    std::fs::write(
        dir.path().join("Svc.java"),
        "package a;\npublic class Svc {\n  @KafkaListener(topics = \"${app.status.topic}\")\n  public void on(String m) {}\n}\n",
    )
    .expect("java");
    let root = dunce::canonicalize(dir.path()).expect("canonicalize");
    let config = Config::load_from_file(&root.join("mesh-mcp.toml")).expect("config");
    let roots = expand_roots(
        &config.workspace.roots,
        &root,
        &config.workspace.workspace_root,
    )
    .expect("roots");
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
    let text = call(
        &state,
        "analyze_impact",
        json!({ "target": "pizza_status" }),
    )
    .await;
    assert!(text.contains("| topic | `PIZZA_STATUS` |"), "{text}");
    for row in text.lines().filter(|l| l.starts_with("| ")) {
        assert!(!row.contains("pizza_status"), "{row}");
    }
}

/// A token-shaped topic is registered (the extractor keeps it) and shown as the redaction marker
/// by the surfaces that print the spelling: the topology group and the trace step. The key it
/// replaces was lower case and also never a name; a normal mixed-case topic beside it still
/// shows as written.
#[tokio::test]
async fn a_token_shaped_spelling_is_masked_in_the_topology_and_the_trace() {
    let marker = "[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]";
    // Built at runtime: the case of the tail is what the old lower-case key hid.
    let token = format!("{}{}", "jobs-", "4eC39HqLyjWDarjtT1zdp7dc");
    let publisher = format!(
        "import {{ connect }} from 'nats';\nexport async function p() {{\n  const nc = await connect({{ servers: 'x' }});\n  nc.publish('{token}', '1');\n  nc.publish('Ok.Mixed', '1');\n}}\n"
    );
    let subscriber = format!(
        "import {{ connect }} from 'nats';\nexport async function s() {{\n  const nc = await connect({{ servers: 'x' }});\n  nc.subscribe('{token}');\n  nc.subscribe('Ok.Mixed');\n  nc.subscribe('Orders.>');\n}}\n"
    );
    let (_dir, state) = workspace_of(&[("pub/main.ts", publisher), ("sub/main.ts", subscriber)]);
    let mesh = call(&state, "visualize_mesh", json!({})).await;
    assert!(!mesh.contains("4eC39Hq"), "{mesh}");
    assert!(mesh.contains(marker), "{mesh}");
    assert!(mesh.contains("Ok.Mixed<br/>"), "{mesh}");
    // A wildcard is a name, not a secret: the gate must not redact it.
    assert!(mesh.contains("Orders.#gt;<br/>"), "{mesh}");
    for direction in ["forward", "reverse"] {
        let trace = call(
            &state,
            "trace_flow",
            json!({ "target": token.to_lowercase(), "direction": direction }),
        )
        .await;
        // The step lines carry the spelling; the site name in the "Chain ends" note and the typed
        // target are not this ticket's (backlog: the site names print as written).
        let steps: Vec<&str> = trace
            .lines()
            .filter(|l| l.contains(". consume `") || l.contains(". produce `"))
            .collect();
        assert_eq!(steps.len(), 1, "{trace}");
        assert!(!steps[0].contains("4eC39Hq"), "{}", steps[0]);
        assert!(steps[0].contains(&format!("`{marker}`")), "{}", steps[0]);
    }
    let impact = call(
        &state,
        "analyze_impact",
        json!({ "target": token.to_lowercase() }),
    )
    .await;
    assert!(!impact.contains("4eC39Hq"), "{impact}");
    assert!(impact.contains(marker), "{impact}");
    let ok = call(&state, "trace_flow", json!({ "target": "ok.mixed" })).await;
    assert!(ok.contains("consume `Ok.Mixed`"), "{ok}");
}
