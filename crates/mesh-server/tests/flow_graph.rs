#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T18: the service map and the chains of `graph --format html|mermaid`, on a hand-written
//! three-service Kafka workspace: orders publishes `orders.created`, billing consumes it and
//! publishes `invoices.issued` from a called function, mail consumes that; billing also
//! consumes `refunds.requested`, which nobody publishes, and orders publishes `audit.trail`,
//! which nobody consumes.

use mesh_core::{expand_roots, AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_parsers::FlowGraph;
use mesh_server::WorkspaceIndexer;
use std::path::Path;
use std::sync::Arc;

const KAFKA: &str = "import { Kafka } from 'kafkajs';\nconst kafka = new Kafka({ brokers: ['b:9092'] });\nconst producer = kafka.producer();\nconst consumer = kafka.consumer({ groupId: 'g' });\n";

fn write(dir: &Path, rel: &str, body: &str) {
    let p = dir.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, body).unwrap();
}

fn workspace() -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "mesh-mcp.toml",
        "[workspace]\nname = \"shop\"\nversion = \"1\"\nroots = [\"svc-orders\", \"svc-billing\", \"svc-mail\"]\n\n[engines.contracts]\nenabled = true\n\n[[engines.contracts.patterns]]\nname = \"legacy-listen\"\nkind = \"topic_consumer\"\nconfidence = \"heuristic\"\nfile_pattern = \"legacy.ts\"\nregex = \"listen\\\\('([^']+)'\\\\)\"\ntarget_group = 1\n",
    );
    write(
        dir.path(),
        "svc-orders/src/orders.ts",
        &format!("{KAFKA}export async function place(): Promise<void> {{\n  await producer.send({{ topic: 'orders.created', messages: [] }});\n  await producer.send({{ topic: 'audit.trail', messages: [] }});\n  await producer.send({{ topic: 'legacy.ping', messages: [] }});\n  await producer.send({{ topic: 'local.tick', messages: [] }});\n}}\nexport async function onTick(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'local.tick' }});\n}}\n"),
    );
    write(
        dir.path(),
        "svc-billing/src/billing.ts",
        &format!("{KAFKA}export async function onOrder(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'orders.created' }});\n  await issue();\n}}\nexport async function issue(): Promise<void> {{\n  await producer.send({{ topic: 'invoices.issued', messages: [] }});\n}}\nexport async function onRefund(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'refunds.requested' }});\n}}\n"),
    );
    write(
        dir.path(),
        "svc-mail/src/mail.ts",
        &format!("{KAFKA}export async function onInvoice(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'invoices.issued' }});\n}}\n"),
    );
    write(
        dir.path(),
        "svc-orders/src/orders.spec.ts",
        &format!("{KAFKA}export async function inTest(): Promise<void> {{\n  await producer.send({{ topic: 'only.in.tests', messages: [] }});\n}}\n"),
    );
    write(
        dir.path(),
        "svc-mail/src/legacy.ts",
        "listen('legacy.ping');\n",
    );
    let root = dunce::canonicalize(dir.path()).unwrap();
    let config = Config::load_from_file(&root.join("mesh-mcp.toml")).unwrap();
    let roots = expand_roots(
        &config.workspace.roots,
        &root,
        &config.workspace.workspace_root,
    )
    .unwrap();
    let audit = Arc::new(AuditLogger::new_in_memory().unwrap());
    let rescan = Arc::new(BackgroundRescanEngine::new().unwrap());
    let state = Arc::new(AppState::new(config, roots, audit, rescan));
    let snapshot =
        WorkspaceIndexer::build_snapshot(&state.config, &state.allowed_roots, None, None, None);
    state.install_snapshot(snapshot);
    (dir, state)
}

fn build(state: &Arc<AppState>) -> FlowGraph {
    let snap = state.snapshot();
    let names = WorkspaceIndexer::repo_names(&state.allowed_roots);
    FlowGraph::build(&snap.contract_graph, "shop", &names, &state.allowed_roots)
}

fn label_of(fg: &FlowGraph, name: &str) -> usize {
    fg.channels
        .iter()
        .position(|c| c.label == name)
        .unwrap_or_else(|| panic!("no channel {name}: {:?}", fg.channels))
}

#[test]
fn one_node_per_service_and_one_edge_per_channel_between_two() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    let names: Vec<&str> = fg.services.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["svc-billing", "svc-mail", "svc-orders"]);
    assert_eq!(fg.grouping, "root");
    let edges: Vec<(&str, &str, Vec<&str>, bool)> = fg
        .edges
        .iter()
        .map(|e| {
            (
                fg.services[e.from].name.as_str(),
                fg.services[e.to].name.as_str(),
                e.channels
                    .iter()
                    .map(|c| fg.channels[*c].label.as_str())
                    .collect(),
                e.dashed,
            )
        })
        .collect();
    assert_eq!(
        edges,
        [
            (
                "svc-billing",
                "svc-mail",
                vec!["kafka:invoices.issued"],
                false
            ),
            (
                "svc-orders",
                "svc-billing",
                vec!["kafka:orders.created"],
                false
            ),
            // A declarative heuristic pattern names no broker: the channel is heuristic, so is its edge.
            ("svc-orders", "svc-mail", vec!["kafka:legacy.ping"], true),
        ]
    );
}

#[test]
fn one_sided_channels_are_listed_with_their_class_and_never_drawn() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    let classes = |label: &str| fg.channels[label_of(&fg, label)].class;
    assert_eq!(classes("kafka:orders.created"), "linked");
    assert_eq!(classes("kafka:audit.trail"), "producer_only");
    assert_eq!(classes("kafka:refunds.requested"), "consumer_only");
    assert_eq!(classes("kafka:local.tick"), "internal");
    assert_eq!(
        fg.edges.len(),
        3,
        "a one-sided or internal channel is not an edge"
    );
    // A consumed channel with no producer has no chain, and the page says so.
    assert!(fg.channels[label_of(&fg, "kafka:refunds.requested")]
        .chain
        .is_none());
    assert!(
        fg.notices
            .iter()
            .any(|n| n.starts_with("1 channel(s) are consumed but no producer")),
        "{:?}",
        fg.notices
    );
}

#[test]
fn a_chain_follows_the_publish_to_the_next_service() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    let ch = &fg.channels[label_of(&fg, "kafka:orders.created")];
    let chain = &fg.chains[ch.chain.expect("chain")];
    let hop = &chain.hops[0];
    assert_eq!(hop.id, "1");
    let steps: Vec<(&str, &str)> = hop
        .steps
        .iter()
        .map(|s| (s.kind, s.name.as_str()))
        .collect();
    assert_eq!(
        steps,
        [
            ("consume", "onOrder"),
            ("call", "issue"),
            ("produce", "invoices.issued"),
        ]
    );
    assert_eq!(hop.next[0].topic, "kafka:invoices.issued");
    assert_eq!(hop.next[0].out, "followed");
    assert_eq!(hop.next[0].ids, ["1.1"]);
    let next = &chain.hops[1];
    assert_eq!(next.id, "1.1");
    assert_eq!(next.end, Some("chain_end"));
    // The chain crosses billing and mail and both channels, and starts at orders.
    let svc: Vec<&str> = chain
        .services
        .iter()
        .map(|i| fg.services[*i].name.as_str())
        .collect();
    assert_eq!(svc, ["svc-billing", "svc-mail", "svc-orders"]);
    assert_eq!(chain.channels.len(), 2);
    assert_eq!(chain.published_by, ["orders.created (src/orders.ts:6)"]);
    assert_eq!(hop.steps[0].topic.as_deref(), Some("kafka:orders.created"));
}

#[test]
fn two_runs_give_the_same_bytes() {
    let (_dir, state) = workspace();
    let (a, b) = (build(&state), build(&state));
    assert_eq!(a.to_html(), b.to_html());
    assert_eq!(a.to_mermaid(), b.to_mermaid());
}

#[test]
fn the_mermaid_map_draws_services_and_labelled_edges_only() {
    let (_dir, state) = workspace();
    let m = build(&state).to_mermaid();
    let lines: Vec<&str> = m.lines().collect();
    assert_eq!(lines[1], "flowchart LR");
    assert_eq!(lines[2], "  s0[\"svc-billing\"]");
    assert!(
        lines.contains(&"  s2 -.->|\"kafka:legacy.ping\"| s1"),
        "{m}"
    );
    assert!(
        lines.contains(&"  s0 -->|\"kafka:invoices.issued\"| s1"),
        "{m}"
    );
    assert!(
        lines.contains(&"  s2 -->|\"kafka:orders.created\"| s0"),
        "{m}"
    );
    assert!(!m.contains("Imports"), "{m}");
    assert!(!m.contains("place"), "no method is drawn: {m}");
}

#[test]
fn the_html_is_self_contained() {
    let (_dir, state) = workspace();
    // The SVG namespace is an identifier, not a request.
    let html = build(&state)
        .to_html()
        .replace("http://www.w3.org/2000/svg", "");
    assert!(html.starts_with("<!doctype html>"));
    for forbidden in [
        "http:", "https:", "src=\"", "<link", "@import", "fetch(", "XMLHttp",
    ] {
        assert!(!html.contains(forbidden), "{forbidden}");
    }
}

#[test]
fn a_site_in_a_test_file_is_left_out_and_counted() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    assert!(
        fg.channels
            .iter()
            .all(|c| !c.label.contains("only.in.tests")),
        "{:?}",
        fg.channels
    );
    assert!(
        fg.notices
            .contains(&"1 test-file site(s) left out".to_string()),
        "{:?}",
        fg.notices
    );
}
