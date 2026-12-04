#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T89: an event answer names the message-like calls of its own files that the graph did not
//! bind, so the agent knows where to complete with grep and keeps trusting the rest.

use mesh_core::{expand_roots, AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::sync::Arc;

const SECTION: &str = "Message-like calls the graph did not bind";
const CLOSING: &str = "These may publish or consume events this answer does not show: read them, or grep the event name.";

/// Publishes at lines 5 and 10 are bound by the declared pattern (a literal `topic:`); the
/// publish at line 15 passes a variable, so the graph cannot bind it. The comment and the string
/// on lines 2 and 4 are decoys.
const ORDERS_TS: &str = "import { bus } from './bus';
// bus.publish(
export function run(name: string) {
  const note = \"bus.emit(\";
  bus.publish({ topic: 'order.created' });


  const pad = 1;
  const pad2 = 2;
  bus.publish({ topic: 'order.created' });


  const pad3 = 3;
  const pad4 = 4;
  bus.publish(name);
}
";

/// Another root: one unbound call, and one whose text carries the name `invoice.paid`.
const RELAY_TS: &str = "export function relay(evt: string) {
  bus.dispatch(evt);
}

export function pay(x: number) {
  billing.invoicePaidPublish(x);
}
";

const CONFIG: &str = "[workspace]
name = \"unbound-test\"
version = \"0\"
roots = [\"svc-a\", \"svc-b\"]

[engines.contracts]
enabled = true

[[engines.contracts.patterns]]
name = \"literal-topic\"
kind = \"topic_producer\"
confidence = \"exact\"
file_pattern = \"*.ts\"
regex = \"topic:\\\\s*'([^']+)'\"
target_group = 1
";

fn state_with(config_extra: &str, orders: &str, relay: &str) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dunce::canonicalize(dir.path()).expect("canonical");
    for (svc, file, body) in [("svc-a", "orders.ts", orders), ("svc-b", "relay.ts", relay)] {
        std::fs::create_dir_all(root.join(svc)).expect("mkdir");
        std::fs::write(root.join(svc).join(file), body).expect("write");
    }
    let mut config = Config::load_from_str(&format!("{CONFIG}{config_extra}")).expect("config");
    config.resolve_workspace_root(&root);
    let roots = expand_roots(
        &config.workspace.roots,
        &root,
        &config.workspace.workspace_root,
    )
    .expect("expand roots");
    let audit = Arc::new(AuditLogger::new_in_memory().expect("audit"));
    let rescan = Arc::new(BackgroundRescanEngine::new().expect("rescan"));
    let state = Arc::new(AppState::new(config, roots, audit, rescan));
    reindex(&state);
    (dir, state)
}

/// Indexes like the daemon: the file stats of the index go to the state's VFS.
fn reindex(state: &AppState) {
    let mut vfs = state.vfs.lock().expect("vfs");
    let snapshot = mesh_server::WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        Some(&mut vfs),
        None,
    );
    drop(vfs);
    state.install_snapshot(snapshot);
}

fn state() -> (tempfile::TempDir, Arc<AppState>) {
    state_with("", ORDERS_TS, RELAY_TS)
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

async fn impact(state: &Arc<AppState>, target: &str) -> String {
    call(state, "analyze_impact", json!({ "target": target })).await
}

#[tokio::test]
async fn analyze_impact_lists_the_unbound_call_of_the_answers_file_and_counts_the_decoys() {
    let (_dir, state) = state();
    let text = impact(&state, "order.created").await;
    assert!(
        text.contains(&format!(
            "{SECTION} (1 in the files of this answer, 3 in the workspace; coverage 40.0 %):"
        )),
        "{text}"
    );
    assert!(
        text.contains("- svc-a/orders.ts:15  bus.publish(name);"),
        "{text}"
    );
    assert!(text.contains(CLOSING), "{text}");
    // The decoys of the other root count in the workspace total and are not listed.
    assert!(!text.contains("svc-b/relay.ts"), "{text}");
    // The bound lines and the comment and string decoys are not unbound calls.
    for line in [
        "orders.ts:5 ",
        "orders.ts:10 ",
        "orders.ts:2 ",
        "orders.ts:4 ",
    ] {
        assert!(!text.contains(line), "{line}: {text}");
    }
}

#[tokio::test]
async fn trace_flow_gets_the_same_section() {
    let (_dir, state) = state();
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "order.created", "entry_kind": "topic", "direction": "reverse" }),
    )
    .await;
    assert!(
        text.contains(&format!(
            "{SECTION} (1 in the files of this answer, 3 in the workspace; coverage 40.0 %):"
        )),
        "{text}"
    );
    assert!(
        text.contains("- svc-a/orders.ts:15  bus.publish(name);"),
        "{text}"
    );
    assert!(!text.contains("svc-b/relay.ts"), "{text}");
}

#[tokio::test]
async fn a_zero_result_query_lists_the_unbound_calls_that_carry_its_name() {
    let (_dir, state) = state();
    let text = impact(&state, "invoice.paid").await;
    assert!(
        text.contains(&format!(
            "{SECTION} (0 in the files of this answer, 3 in the workspace; coverage 40.0 %; 1 match the queried name):"
        )),
        "{text}"
    );
    assert!(
        text.contains("- svc-b/relay.ts:6  billing.invoicePaidPublish(x);"),
        "{text}"
    );
    // Calls that do not carry the name are counted, not listed.
    assert!(!text.contains("bus.dispatch(evt)"), "{text}");
    assert!(!text.contains("bus.publish(name)"), "{text}");
}

#[tokio::test]
async fn a_zero_result_query_with_no_name_match_gets_the_totals_line_only() {
    let (_dir, state) = state();
    let text = impact(&state, "shipment.lost").await;
    assert!(text.contains("(scan reads JS, TS, Python, C#, Go, Rust, Java source; tests and generated files excluded)"), "{text}");
    assert!(
        text.contains("read the unbound calls with `mesh-mcp coverage`, or grep the event name."),
        "{text}"
    );
    assert!(
        text.contains("coverage 40.0 %: 3 unbound message-like calls in the workspace"),
        "{text}"
    );
    assert!(!text.contains(SECTION), "{text}");
    assert!(!text.contains("relay.ts:"), "{text}");
}

/// Ten bound publishes (a line apart by five), so one unbound call elsewhere is 90.9 %.
fn many_bound(extra: &str) -> String {
    let mut src = String::from("import { bus } from './bus';\n");
    for _ in 0..10 {
        src.push_str("  bus.publish({ topic: 'order.created' });\n\n\n\n\n");
    }
    src.push_str(extra);
    src
}

#[tokio::test]
async fn a_well_covered_workspace_gets_one_line_and_no_list() {
    let relay = "export function relay(evt: string) {\n  bus.dispatch(evt);\n}\n";
    let (_dir, state) = state_with("", &many_bound(""), relay);
    let text = impact(&state, "order.created").await;
    assert!(
        text.contains("coverage 90.9 %: 1 unbound message-like calls in the workspace"),
        "{text}"
    );
    assert!(!text.contains(SECTION), "{text}");
    assert!(!text.contains("relay.ts"), "{text}");
}

#[tokio::test]
async fn a_well_covered_workspace_still_lists_what_the_answers_own_files_hold() {
    let relay = "export function relay() {\n  const a = 1;\n}\n";
    let (_dir, state) = state_with("", &many_bound("  bus.publish(name);\n"), relay);
    let text = impact(&state, "order.created").await;
    assert!(
        text.contains(&format!(
            "{SECTION} (1 in the files of this answer, 1 in the workspace; coverage 90.9 %):"
        )),
        "{text}"
    );
    assert!(
        text.contains("- svc-a/orders.ts:52  bus.publish(name);"),
        "{text}"
    );
}

#[tokio::test]
async fn a_workspace_without_unbound_calls_gets_no_section() {
    let relay = "export function relay() {\n  const a = 1;\n}\n";
    let orders = ORDERS_TS.replace("  bus.publish(name);\n", "");
    let (_dir, state) = state_with("", &orders, relay);
    let text = impact(&state, "order.created").await;
    assert!(!text.contains("message-like"), "{text}");
    assert!(!text.contains(SECTION), "{text}");
}

#[tokio::test]
async fn an_ignored_candidate_is_not_listed_and_leaves_the_counts() {
    let ignore = "\n[[coverage.ignore]]\npath = \"svc-a/orders.ts\"\nline = 15\nreason = \"test double, not a message\"\n";
    let (_dir, state) = state_with(ignore, ORDERS_TS, RELAY_TS);
    let text = impact(&state, "order.created").await;
    // The call in the answer's file is ignored: nothing to list there, two left in the workspace.
    assert!(!text.contains("orders.ts:15"), "{text}");
    assert!(!text.contains(SECTION), "{text}");
    assert!(
        text.contains("coverage 50.0 % (raw 40.0 % before 1 ignored): 2 unbound message-like calls in the workspace"),
        "{text}"
    );
}

#[tokio::test]
async fn a_credential_shaped_call_text_is_masked() {
    let token = ["abcd1234", "efgh5678", "ijkl9012"].concat();
    let orders = ORDERS_TS.replace(
        "  bus.publish(name);\n",
        &format!("  bus.publish(name, '{token}');\n"),
    );
    let (_dir, state) = state_with("", &orders, RELAY_TS);
    let text = impact(&state, "order.created").await;
    assert!(
        text.contains("- svc-a/orders.ts:15  bus.publish(name, '[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]');"),
        "{text}"
    );
    assert!(!text.contains(&token), "{text}");
}

#[tokio::test]
async fn a_new_snapshot_gets_a_new_scan() {
    let (dir, state) = state();
    let first = impact(&state, "order.created").await;
    assert!(
        first.contains("in the workspace; coverage 40.0 %"),
        "{first}"
    );
    // A second answer of the same snapshot is the same text.
    assert_eq!(first, impact(&state, "order.created").await);
    let root = dunce::canonicalize(dir.path()).expect("canonical");
    std::fs::write(
        root.join("svc-b/relay.ts"),
        "export function relay() {\n  const a = 1;\n}\n",
    )
    .expect("rewrite");
    reindex(&state);
    let second = impact(&state, "order.created").await;
    assert!(
        second.contains(&format!(
            "{SECTION} (1 in the files of this answer, 1 in the workspace; coverage 66.7 %):"
        )),
        "{second}"
    );
}

#[tokio::test]
async fn a_well_covered_workspace_does_not_list_name_matches_of_a_zero_result_query() {
    let relay = "export function pay(x: number) {\n  billing.invoicePaidPublish(x);\n}\n";
    let (_dir, state) = state_with("", &many_bound(""), relay);
    let text = impact(&state, "invoice.paid").await;
    assert!(
        text.contains("coverage 90.9 %: 1 unbound message-like calls in the workspace"),
        "{text}"
    );
    assert!(!text.contains("invoicePaidPublish"), "{text}");
    assert!(!text.contains(SECTION), "{text}");
}

#[tokio::test]
async fn a_file_edited_since_the_index_is_left_out_and_counted() {
    let (dir, state) = state();
    let root = dunce::canonicalize(dir.path()).expect("canonical");
    // Two lines on top shift every call: the graph still holds the old lines.
    let shifted = format!("// a\n// b\n{ORDERS_TS}");
    std::fs::write(root.join("svc-a/orders.ts"), shifted).expect("edit");
    let text = impact(&state, "order.created").await;
    assert!(
        text.contains("1 files changed since the last index were not scanned"),
        "{text}"
    );
    // Nothing of the edited file is reported as unbound, at the old line or the shifted one.
    for line in [
        "orders.ts:15 ",
        "orders.ts:17 ",
        "orders.ts:7 ",
        "orders.ts:12 ",
    ] {
        assert!(!text.contains(line), "{line}: {text}");
    }
    // After the rescan lands the file is scanned again at its new lines.
    reindex(&state);
    let text = impact(&state, "order.created").await;
    assert!(!text.contains("files changed since"), "{text}");
    assert!(
        text.contains("- svc-a/orders.ts:17  bus.publish(name);"),
        "{text}"
    );
}

#[tokio::test]
async fn only_the_first_page_carries_the_section() {
    let (_dir, state) = state();
    let first = call(
        &state,
        "analyze_impact",
        json!({ "target": "order.created", "limit": 1 }),
    )
    .await;
    assert!(first.contains(SECTION), "{first}");
    let second = call(
        &state,
        "analyze_impact",
        json!({ "target": "order.created", "limit": 1, "offset": 1 }),
    )
    .await;
    assert!(second.contains("More rows"), "{second}");
    assert!(!second.contains(SECTION), "{second}");
    assert!(!second.contains("unbound message-like calls"), "{second}");
}

#[tokio::test]
async fn rows_get_the_unbound_calls_elsewhere_that_carry_the_name() {
    let relay = "export function relay(evt: string) {\n  bus.emit(orderCreatedFallback);\n  bus.dispatch(evt);\n}\n";
    let (_dir, state) = state_with("", ORDERS_TS, relay);
    let text = impact(&state, "order.created").await;
    let at = text
        .find("elsewhere, matching the queried name:")
        .expect("marker");
    assert!(
        text[..at].contains("- svc-a/orders.ts:15  bus.publish(name);"),
        "{text}"
    );
    assert!(
        text[at..].contains("- svc-b/relay.ts:2  bus.emit(orderCreatedFallback);"),
        "{text}"
    );
    // The call that does not carry the name stays counted and unlisted.
    assert!(!text.contains("bus.dispatch(evt)"), "{text}");
}

#[tokio::test]
async fn a_trace_flow_page_with_the_section_stays_within_the_page_budget() {
    // 60 bound publishes: more hops than one page holds.
    let mut orders = String::from("import { bus } from './bus';\n");
    for _ in 0..60 {
        orders.push_str("  bus.publish({ topic: 'order.created' });\n\n\n\n\n");
    }
    orders.push_str("  bus.publish(name);\n");
    let relay = "export function relay() {\n  const a = 1;\n}\n";
    let (_dir, state) = state_with("", &orders, relay);
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "order.created", "entry_kind": "topic", "direction": "reverse", "fan_out": 50, "view": "hops" }),
    )
    .await;
    assert!(text.contains("More hops"), "{text}");
    assert!(text.contains(SECTION), "{text}");
    assert!(text.len() <= 5000, "{}", text.len());
    // A later page does not repeat it.
    let later = call(
        &state,
        "trace_flow",
        json!({ "target": "order.created", "entry_kind": "topic", "direction": "reverse", "fan_out": 50, "view": "hops", "offset": 5 }),
    )
    .await;
    assert!(later.contains("Hop"), "{later}");
    assert!(!later.contains(SECTION), "{later}");
    assert!(!later.contains("unbound message-like calls"), "{later}");
}
