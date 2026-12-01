#![cfg(feature = "ask-mesh")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! `ask_mesh` prototype: copies grouped and recoverable, each file written once, paging
//! announced, deterministic, and no credential from a quoted source line.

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

async fn ask(state: &Arc<AppState>, args: Value) -> String {
    let res = ToolRegistry::call_tool("ask_mesh", args, state.clone())
        .await
        .expect("tool call");
    assert_eq!(res["isError"], json!(false), "{res}");
    res["content"][0]["text"].as_str().unwrap().to_string()
}

/// One app: `order.created` -> `BillingService.charge` -> `payment.requested`. The publish
/// line carries `secret` inline.
fn app(root: &Path, dir: &str, secret: &str) {
    write(
        root,
        &format!("{dir}/billing.controller.ts"),
        "import { Controller } from '@nestjs/common';\nimport { EventPattern } from '@nestjs/microservices';\nimport { BillingService } from './billing.service';\n\n@Controller()\nexport class BillingController {\n  constructor(private readonly billing: BillingService) {}\n\n  @EventPattern('order.created')\n  onOrder(data: unknown) {\n    this.billing.charge(data);\n  }\n}\n",
    );
    write(
        root,
        &format!("{dir}/billing.service.ts"),
        &format!("import {{ ClientProxy }} from '@nestjs/microservices';\n\nexport class BillingService {{\n  constructor(private readonly client: ClientProxy) {{}}\n\n  charge(data: unknown) {{\n    this.client.emit('payment.requested', {{ data, apiKey: '{secret}' }});\n  }}\n}}\n"),
    );
}

#[tokio::test]
async fn copies_are_grouped_recoverable_and_masked() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    let secret = ["hunt", "er2-prod"].concat();
    app(&root, "apps/a", &secret);
    app(&root, "apps/b", &secret);
    let state = state_for(&root);

    let text = ask(&state, json!({"event": "order.created"})).await;
    assert_eq!(text, ask(&state, json!({"event": "order.created"})).await);
    assert!(!text.contains("er2-prod"), "{text}");
    assert!(text.contains("2 hop(s), 1 distinct sequence(s)"), "{text}");
    assert!(text.contains("(level 1, 2 copies)"), "{text}");
    assert!(text.contains("also at: "), "{text}");
    // The consume site is the method line, as in trace_flow (the decorator is the line above).
    assert!(
        text.contains(
            "F1:10 | `onOrder(data: unknown) {` ; topic line `@EventPattern('order.created')` (:9)"
        ),
        "{text}"
    );
    assert!(text.contains("this.billing.charge(data);"), "{text}");
    assert!(
        text.contains(
            "No consumer statically resolved (not proof of absence): `payment.requested`"
        ),
        "{text}"
    );
    for file in [
        "apps/a/billing.service.ts",
        "apps/b/billing.service.ts",
        "apps/a/billing.controller.ts",
        "apps/b/billing.controller.ts",
    ] {
        assert_eq!(text.matches(file).count(), 1, "{file}\n{text}");
    }

    let expanded = ask(&state, json!({"event": "order.created", "expand": 1})).await;
    assert!(expanded.contains("copy 1: "), "{expanded}");
    assert!(expanded.contains("copy 2: "), "{expanded}");
    assert!(!expanded.contains("er2-prod"), "{expanded}");
}

#[tokio::test]
async fn a_long_chain_is_paged_and_says_so() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    for i in 0..60 {
        write(
            &root,
            &format!("services/consumer-number-{i}/handler.ts"),
            &format!("import {{ EventPattern, ClientProxy }} from '@nestjs/microservices';\n\nexport class Handler{i} {{\n  constructor(private readonly client: ClientProxy) {{}}\n\n  @EventPattern('order.created')\n  onOrder{i}(data: unknown) {{\n    this.client.emit('downstream.event.number.{i}', data);\n  }}\n}}\n"),
        );
    }
    let state = state_for(&root);
    let first = ask(&state, json!({"event": "order.created"})).await;
    assert!(first.len() <= 5_000, "{} bytes", first.len());
    assert!(first.contains("PARTIAL: sequences S1-S"), "{first}");
    assert!(first.contains("fan_out left 40 branch(es)"), "{first}");
    let next: u32 = first
        .split("`offset: ")
        .nth(1)
        .and_then(|s| s.split('`').next())
        .unwrap()
        .parse()
        .unwrap();
    let second = ask(&state, json!({"event": "order.created", "offset": next})).await;
    assert!(
        second.contains(&format!("\nS{} (level 1", next + 1)),
        "{second}"
    );

    let none = ask(&state, json!({"event": "never.heard.of"})).await;
    assert!(none.contains("This is not proof of absence"), "{none}");
}
