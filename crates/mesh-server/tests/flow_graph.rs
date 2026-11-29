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

const HEURISTIC_PATTERN: &str = "\n[[engines.contracts.patterns]]\nname = \"legacy-listen\"\nkind = \"topic_consumer\"\nconfidence = \"heuristic\"\nfile_pattern = \"legacy.ts\"\nregex = \"listen\\\\('([^']+)'\\\\)\"\ntarget_group = 1\n";

/// A temporary workspace: one root per directory of `roots`, with `files` written under it.
fn workspace_of(roots: &[&str], files: &[(&str, String)]) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().unwrap();
    let list: Vec<String> = roots.iter().map(|r| format!("{r:?}")).collect();
    write(
        dir.path(),
        "mesh-mcp.toml",
        &format!(
            "[workspace]\nname = \"shop\"\nversion = \"1\"\nroots = [{}]\n\n[engines.contracts]\nenabled = true\n{HEURISTIC_PATTERN}",
            list.join(", ")
        ),
    );
    for (rel, body) in files {
        write(dir.path(), rel, body);
    }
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

fn workspace() -> (tempfile::TempDir, Arc<AppState>) {
    workspace_of(
        &["svc-orders", "svc-billing", "svc-mail", "svc-audit"],
        &[
            (
                "svc-orders/src/orders.ts",
                format!("{KAFKA}export async function place(): Promise<void> {{\n  await producer.send({{ topic: 'orders.created', messages: [] }});\n  await producer.send({{ topic: 'audit.trail', messages: [] }});\n  await producer.send({{ topic: 'legacy.ping', messages: [] }});\n  await producer.send({{ topic: 'ship', messages: [] }});\n  await producer.send({{ topic: 'local.tick', messages: [] }});\n}}\nexport async function onTick(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'local.tick' }});\n}}\nexport async function onLoop(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'loop.back' }});\n  await producer.send({{ topic: 'loop.back', messages: [] }});\n}}\n"),
            ),
            (
                "svc-billing/src/billing.ts",
                format!("{KAFKA}export async function onOrder(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'orders.created' }});\n  await issue();\n}}\nexport async function issue(): Promise<void> {{\n  await producer.send({{ topic: 'invoices.issued', messages: [] }});\n}}\nexport async function onRefund(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'refunds.requested' }});\n}}\n"),
            ),
            (
                "svc-mail/src/mail.ts",
                format!("{KAFKA}export async function onInvoice(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'invoices.issued' }});\n}}\n"),
            ),
            // The audit service consumes `ship` through the Kafka client (exact); the mail service
            // through a declarative heuristic pattern: the same channel, two pairs.
            (
                "svc-audit/src/audit.ts",
                format!("{KAFKA}export async function onShip(): Promise<void> {{\n  await consumer.subscribe({{ topic: 'ship' }});\n}}\n"),
            ),
            (
                "svc-mail/src/legacy.ts",
                "listen('legacy.ping');\nlisten('ship');\n".to_string(),
            ),
            (
                "svc-orders/src/orders.spec.ts",
                format!("{KAFKA}export async function inTest(): Promise<void> {{\n  await producer.send({{ topic: 'only.in.tests', messages: [] }});\n}}\n"),
            ),
        ],
    )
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

/// `(from, to, channel labels, dashed)` of every edge, by name.
fn edge_rows(fg: &FlowGraph) -> Vec<(String, String, Vec<String>, bool)> {
    fg.edges
        .iter()
        .map(|e| {
            (
                fg.services[e.from].name.clone(),
                fg.services[e.to].name.clone(),
                e.channels
                    .iter()
                    .map(|c| fg.channels[*c].label.clone())
                    .collect(),
                e.dashed,
            )
        })
        .collect()
}

fn row(from: &str, to: &str, chans: &[&str], dashed: bool) -> (String, String, Vec<String>, bool) {
    (
        from.to_string(),
        to.to_string(),
        chans.iter().map(|c| c.to_string()).collect(),
        dashed,
    )
}

#[test]
fn one_node_per_service_and_one_edge_per_pair_of_services() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    let names: Vec<&str> = fg.services.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        names,
        ["svc-audit", "svc-billing", "svc-mail", "svc-orders"]
    );
    assert_eq!(fg.grouping, "root");
    assert_eq!(
        edge_rows(&fg),
        [
            row("svc-billing", "svc-mail", &["kafka:invoices.issued"], false),
            row("svc-orders", "svc-audit", &["kafka:ship"], false),
            row(
                "svc-orders",
                "svc-billing",
                &["kafka:orders.created"],
                false
            ),
            row(
                "svc-orders",
                "svc-mail",
                &["kafka:legacy.ping", "kafka:ship"],
                true
            ),
        ]
    );
}

#[test]
fn an_edge_is_styled_by_the_confidence_of_its_own_pair() {
    // `ship` is one channel: its consumer in svc-audit uses the Kafka client (exact), the one
    // in svc-mail a heuristic pattern. Only the mail pair is dashed.
    let (_dir, state) = workspace();
    let fg = build(&state);
    let rows = edge_rows(&fg);
    assert!(rows.contains(&row("svc-orders", "svc-audit", &["kafka:ship"], false)));
    assert!(rows
        .iter()
        .any(|r| r.1 == "svc-mail" && r.0 == "svc-orders" && r.3));
}

#[test]
fn one_sided_and_internal_channels_are_listed_with_their_class_and_never_drawn() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    let classes = |label: &str| fg.channels[label_of(&fg, label)].class;
    assert_eq!(classes("kafka:orders.created"), "linked");
    assert_eq!(classes("kafka:audit.trail"), "producer_only");
    assert_eq!(classes("kafka:refunds.requested"), "consumer_only");
    assert_eq!(classes("kafka:local.tick"), "internal");
    assert_eq!(fg.edges.len(), 4);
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
fn the_matrix_has_one_cell_per_pair_with_totals() {
    let (_dir, state) = workspace();
    let fg = build(&state);
    // Services: audit 0, billing 1, mail 2, orders 3.
    let cells: Vec<(usize, usize, usize, bool)> = fg
        .edges
        .iter()
        .chain(&fg.internal)
        .map(|e| (e.from, e.to, e.channels.len(), e.dashed))
        .collect();
    assert_eq!(
        cells,
        [
            (1, 2, 1, false),
            (3, 0, 1, false),
            (3, 1, 1, false),
            (3, 2, 2, true),
            (3, 3, 2, false),
        ]
    );
    assert_eq!(fg.internal[0].from, fg.internal[0].to);
    // Distinct channels published onto / consumed from a service of the matrix.
    assert_eq!(fg.row_totals, [0, 1, 0, 5]);
    assert_eq!(fg.col_totals, [1, 1, 3, 2]);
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
    assert_eq!(lines[2], "  s0[\"svc-audit\"]");
    assert!(lines.contains(&"  s3 -.->|\"2 channels\"| s2"), "{m}");
    assert!(lines.contains(&"  s3 -->|\"kafka:ship\"| s0"), "{m}");
    assert!(
        lines.contains(&"  s1 -->|\"kafka:invoices.issued\"| s2"),
        "{m}"
    );
    assert!(!m.contains("Imports"), "{m}");
    assert!(!m.contains("place"), "no method is drawn: {m}");
    // Comment lines are plain text: no entity escapes.
    for l in lines.iter().filter(|l| l.starts_with("%%")) {
        assert!(!l.contains("#40;") && !l.contains("#41;"), "{l}");
    }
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

fn kafka_file(body: &str) -> String {
    format!("{KAFKA}export async function f(): Promise<void> {{\n{body}}}\n")
}

#[test]
fn a_service_name_with_spaces_parentheses_or_accents_is_shown_and_stays_distinct() {
    let (_dir, state) = workspace_of(
        &["svc a", "svc b", "caf\u{e9}", "pay(v2)"],
        &[
            (
                "svc a/src/a.ts",
                kafka_file("  await producer.send({ topic: 'x.one', messages: [] });\n"),
            ),
            (
                "svc b/src/b.ts",
                kafka_file("  await consumer.subscribe({ topic: 'x.one' });\n"),
            ),
            (
                "caf\u{e9}/src/c.ts",
                kafka_file("  await consumer.subscribe({ topic: 'x.one' });\n  await producer.send({ topic: 'x.two', messages: [] });\n"),
            ),
            (
                "pay(v2)/src/d.ts",
                kafka_file("  await consumer.subscribe({ topic: 'x.two' });\n"),
            ),
        ],
    );
    let fg = build(&state);
    let names: Vec<&str> = fg.services.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["caf\u{e9}", "pay(v2)", "svc a", "svc b"]);
    assert_eq!(
        edge_rows(&fg),
        [
            row("caf\u{e9}", "pay(v2)", &["kafka:x.two"], false),
            row("svc a", "caf\u{e9}", &["kafka:x.one"], false),
            row("svc a", "svc b", &["kafka:x.one"], false),
        ]
    );
    assert!(
        fg.channels.iter().all(|c| c.class == "linked"),
        "{:?}",
        fg.channels
    );
}

#[test]
fn a_topic_with_unicode_or_spaces_is_shown_but_secret_shaped_names_are_not() {
    // Built at run time: no source line looks like a credential.
    let api = format!("api_key_{}", "zq7731");
    let pw = format!("hunter2-{}", "CANARYP");
    let conn = format!("postgres://{}:{}@h/db", "u", "pw");
    let (_dir, state) = workspace_of(
        &["svc-a"],
        &[(
            "svc-a/src/a.ts",
            kafka_file(&format!(
                "  await producer.send({{ topic: 'commande-\u{e9}t\u{e9}', messages: [] }});\n  await producer.send({{ topic: '{api}', messages: [] }});\n  await producer.send({{ topic: '${{DB_PASSWORD:{pw}}}', messages: [] }});\n  await producer.send({{ topic: '{conn}', messages: [] }});\n"
            )),
        )],
    );
    let fg = build(&state);
    let labels: Vec<&str> = fg.channels.iter().map(|c| c.label.as_str()).collect();
    assert!(
        labels.contains(&"kafka:commande-\u{e9}t\u{e9}"),
        "{labels:?}"
    );
    let page = format!("{}{}", fg.to_html(), fg.to_mermaid());
    for canary in [api.as_str(), &pw, &conn, "zq7731", "CANARYP", "u:pw"] {
        assert!(!page.contains(canary), "{canary} leaked");
    }
}

#[test]
fn over_the_service_cap_the_classes_are_decided_before_the_cut() {
    // 64 services: svc000..svc030 publish t0..t30, svc031..svc061 consume them, svc062 is a
    // second producer of t0, svc063 a second consumer of t1. The cap (60, ties by name) drops
    // svc060..svc063: t29 and t30 lose their only consumer, t0 a producer, t1 a consumer. They
    // stay "linked" (decided before the cut), never "producer only".
    let roots: Vec<String> = (0..64).map(|i| format!("svc{i:03}")).collect();
    let refs: Vec<&str> = roots.iter().map(String::as_str).collect();
    let paths: Vec<String> = (0..64).map(|i| format!("svc{i:03}/src/x.ts")).collect();
    let send = |t: usize| {
        kafka_file(&format!(
            "  await producer.send({{ topic: 't{t}', messages: [] }});\n"
        ))
    };
    let recv = |t: usize| {
        kafka_file(&format!(
            "  await consumer.subscribe({{ topic: 't{t}' }});\n"
        ))
    };
    let files: Vec<(&str, String)> = paths
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let body = match i {
                0..=30 => send(i),
                31..=61 => recv(i - 31),
                62 => send(0),
                _ => recv(1),
            };
            (p.as_str(), body)
        })
        .collect();
    let (_dir, state) = workspace_of(&refs, &files);
    let fg = build(&state);
    assert_eq!(fg.services.len(), 60);
    assert_eq!(fg.channels.len(), 31);
    assert!(
        fg.channels.iter().all(|c| c.class == "linked"),
        "{:?}",
        fg.channels
    );
    assert!(fg
        .channels
        .iter()
        .all(|c| c.producers.iter().chain(&c.consumers).all(|i| *i < 60)));
    assert_eq!(fg.edges.len(), 29);
    assert!(
        fg.notices.contains(
            &"4 more service(s) with event channels are not drawn (cap 60): 0 channel(s) that only they touch are not listed; the other channels keep only their drawn side".to_string()
        ),
        "{:?}",
        fg.notices
    );
    assert!(
        fg.notices
            .contains(&"4 edge(s) to or from the services over the cap are not drawn".to_string()),
        "{:?}",
        fg.notices
    );
}

#[test]
fn a_topic_the_engine_does_not_expand_is_not_worded_as_the_hop_cap() {
    // onRing consumes ring.in and ring.out and publishes ring.out: the publish leads back to
    // the entry already traced. The engine reports it with its hop-limit outcome although no
    // cap was hit; the page words it "stopped".
    let (_dir, state) = workspace_of(
        &["a", "b"],
        &[
            (
                "a/src/a.ts",
                kafka_file("  await producer.send({ topic: 'ring.in', messages: [] });\n"),
            ),
            (
                "b/src/b.ts",
                kafka_file("  await consumer.subscribe({ topic: 'ring.in' });\n  await consumer.subscribe({ topic: 'ring.out' });\n  await producer.send({ topic: 'ring.out', messages: [] });\n"),
            ),
        ],
    );
    let fg = build(&state);
    let ch = &fg.channels[label_of(&fg, "kafka:ring.in")];
    let chain = &fg.chains[ch.chain.expect("chain")];
    let next = &chain.hops[0].next[0];
    assert_eq!(next.topic, "kafka:ring.out");
    assert_eq!(next.out, "stopped");
    assert!(chain.notes.is_empty(), "{:?}", chain.notes);
}
