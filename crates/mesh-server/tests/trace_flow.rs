#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T3: `trace_flow` on the committed fixtures, and its agreement with
//! `analyze_impact` past depth 1 (both run the chain engine of `contracts::flow`).

mod common;

use mesh_core::{expand_roots, AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

fn state_for(rel: &str) -> Arc<AppState> {
    let dir = dunce::canonicalize(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(rel),
    )
    .expect("canonicalize fixture");
    let config = Config::load_from_file(&dir.join("mesh-mcp.toml")).expect("fixture config");
    let roots = expand_roots(
        &config.workspace.roots,
        &dir,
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
    state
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

/// `(role, root, path:line)` of the producer / consumer rows of an impact matrix.
fn matrix_sites(text: &str) -> BTreeSet<(String, String)> {
    text.lines()
        .filter(|l| l.starts_with("| ") && !l.starts_with("| #"))
        .filter_map(|l| {
            let cells: Vec<&str> = l.split(" | ").collect();
            let role = cells.get(2)?.trim();
            let loc = cells.get(5)?.trim().trim_matches('`');
            (role == "producer" || role == "consumer").then(|| (role.to_string(), loc.to_string()))
        })
        .collect()
}

/// `(role, path:line)` of the consume / produce steps of a trace, plus the consumers its "Depth
/// limit reached" note names (reached, not expanded). Read from the text with its places written
/// out (`common::plain`); a hop that repeats a sequence (`= S2: place | place`) takes the roles of
/// the steps that sequence printed.
fn trace_sites(text: &str) -> BTreeSet<(String, String)> {
    let text = common::plain(text);
    let mut out: BTreeSet<(String, String)> = text
        .lines()
        .filter(|l| l.starts_with("**Depth limit reached**"))
        .flat_map(|l| l.split("(`").skip(1).filter_map(|x| x.split('`').next()))
        .filter_map(|loc| Some(("consumer".to_string(), loc.rsplit(' ').next()?.to_string())))
        .collect();
    let mut roles: std::collections::HashMap<String, Vec<Option<&str>>> = Default::default();
    let mut current: Option<String> = None;
    let site = |place: &str| -> String {
        let at = place
            .trim_start_matches('`')
            .split('`')
            .next()
            .unwrap_or("");
        at.rsplit(' ').next().unwrap_or("").to_string()
    };
    for l in text.lines() {
        if let Some(rest) = l.strip_prefix("### Hop ") {
            current = rest
                .rsplit_once(" S")
                .filter(|(_, n)| n.chars().all(|c| c.is_ascii_digit()))
                .map(|(_, n)| format!("S{n}"));
            if let Some(c) = &current {
                roles.insert(c.clone(), Vec::new());
            }
            continue;
        }
        if let (true, Some((_, tail))) = (l.starts_with("Hop "), l.split_once(" = S")) {
            let (n, places) = tail.split_once(": ").unwrap_or(("", ""));
            let places = places.split(" -> ").next().unwrap_or("");
            for (k, place) in places.split(" | ").enumerate() {
                let role = roles
                    .get(&format!("S{n}"))
                    .and_then(|r| r.get(k))
                    .copied()
                    .flatten();
                if let Some(role) = role {
                    out.insert((role.to_string(), site(place)));
                }
            }
            continue;
        }
        let Some((num, rest)) = l.split_once(". ") else {
            continue;
        };
        if num.is_empty() || !num.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let role = if rest.starts_with("consume ") {
            Some("consumer")
        } else if rest.starts_with("produce ") {
            Some("producer")
        } else {
            None
        };
        if let Some(c) = &current {
            roles.entry(c.clone()).or_default().push(role);
        }
        let (Some(role), Some(at)) = (role, rest.split(" at `").nth(1)) else {
            continue;
        };
        // A multi-root answer prefixes the root label (`svc/a main.ts:3`): the matrix has a Root column.
        out.insert((role.to_string(), site(at)));
    }
    out
}

/// analyze_impact at `depth` and trace_flow at `event_depth = depth - 1` list
/// the same producer and consumer sites, both minus the entry topic's own
/// producers (direct rows of the matrix; a forward trace starts at the consumers).
async fn assert_agree(rel: &str, topic: &str, depth: u8) {
    let state = state_for(rel);
    let matrix = call(
        &state,
        "analyze_impact",
        json!({ "target": topic, "depth": depth, "limit": 200 }),
    )
    .await;
    let trace = call(
        &state,
        "trace_flow",
        json!({ "target": topic, "event_depth": depth - 1, "fan_out": 50 }),
    )
    .await;
    let direct = call(
        &state,
        "analyze_impact",
        json!({ "target": topic, "limit": 200 }),
    )
    .await;
    let upstream: BTreeSet<(String, String)> = matrix_sites(&direct)
        .into_iter()
        .filter(|(r, _)| r == "producer")
        .collect();
    let m: BTreeSet<_> = matrix_sites(&matrix)
        .difference(&upstream)
        .cloned()
        .collect();
    // A consumer node that carries its own Produces edge (a handler-anchored
    // publish) is a consumer row only in the matrix, as in 8.x.
    let mut t = trace_sites(&trace);
    let consumers: BTreeSet<String> = t
        .iter()
        .filter(|(r, _)| r == "consumer")
        .map(|(_, l)| l.clone())
        .collect();
    t.retain(|(r, l)| r == "consumer" || !consumers.contains(l));
    // A producer of the entry topic reached again (a cycle) is a direct row.
    let t: BTreeSet<_> = t.difference(&upstream).cloned().collect();
    assert_eq!(m, t, "{rel} {topic} depth {depth}\n{matrix}\n{trace}");
}

#[tokio::test]
async fn analyze_impact_agrees_with_trace_flow_on_the_fixtures() {
    for depth in [2, 3, 4] {
        assert_agree("examples/eda/layered-ts", "order.requested", depth).await;
        assert_agree("examples/eda/layered-ts", "stock.reserved", depth).await;
        assert_agree("examples/polyglot-shop", "order-created-topic", depth).await;
        assert_agree("examples/unresolved-flow", "chain:0", depth).await;
        assert_agree("examples/unresolved-flow", "cycle:a", depth).await;
        assert_agree("examples/eda/layered-go", "orders.placed", depth).await;
    }
}

#[tokio::test]
async fn layered_ts_forward_and_reverse_chains() {
    let state = state_for("examples/eda/layered-ts");
    let forward = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "POST /orders", "event_depth": 5 }),
        )
        .await,
    );
    // Route -> order service -> inventory -> publisher -> stock.reserved -> shipping -> ...
    let order = [
        "src/order.controller.ts:9",
        "src/order.service.ts:8",
        "src/inventory.service.ts:8",
        "src/stock.publisher.ts:8",
        "src/stock.publisher.ts:9",
        "src/shipping.consumer.ts:10",
        "src/shipment.publisher.ts:9",
        "src/notifiers.ts:15",
    ];
    let mut pos = 0;
    for loc in order {
        let at = forward[pos..]
            .find(loc)
            .unwrap_or_else(|| panic!("{loc} missing or out of order\n{forward}"));
        pos += at;
    }
    assert!(forward.contains("[injected_field, ambiguous]"), "{forward}");
    let reverse = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "stock.reserved", "direction": "reverse" }),
        )
        .await,
    );
    assert!(
        reverse.contains("called by `OrderService.place`"),
        "{reverse}"
    );
    assert!(reverse.contains("route `POST /orders`"), "{reverse}");
    assert!(reverse.contains("-> Chain starts here."), "{reverse}");
}

#[tokio::test]
async fn trace_flow_output_is_deterministic_across_indexes() {
    let args = json!({ "target": "order.requested", "event_depth": 5 });
    let a = call(
        &state_for("examples/eda/layered-ts"),
        "trace_flow",
        args.clone(),
    )
    .await;
    let b = call(&state_for("examples/eda/layered-ts"), "trace_flow", args).await;
    assert_eq!(a, b);
}

#[tokio::test]
async fn trace_flow_rejects_unknown_fields_and_says_no_entry() {
    let state = state_for("examples/eda/layered-ts");
    let res = ToolRegistry::call_tool(
        "trace_flow",
        json!({ "target": "x", "depth": 3 }),
        state.clone(),
    )
    .await
    .expect("tool call");
    assert_eq!(res["isError"], json!(true), "{res}");
    let none = call(
        &state,
        "trace_flow",
        json!({ "target": "NoSuchHandler.run" }),
    )
    .await;
    assert!(none.contains("No entry matched"), "{none}");
}

/// Go (T2b): producers and consumers sit on the `kafka.Writer` / `ReaderConfig`
/// construction line inside `NewT`; the chain starts from the methods of `T`.
#[tokio::test]
async fn layered_go_chain_through_constructor_anchored_sites() {
    let state = state_for("examples/eda/layered-go");
    let text =
        common::plain(&call(&state, "trace_flow", json!({ "target": "orders.placed" })).await);
    let mut pos = 0;
    for loc in [
        "consumer.go:14",
        "`OrderConsumer.Run`",
        "service.go:14",
        "publisher.go:22",
        "publisher.go:18",
        "billing.go:38",
        "billing.go:13",
    ] {
        pos += text[pos..]
            .find(loc)
            .unwrap_or_else(|| panic!("{loc} missing or out of order\n{text}"));
    }
}

fn temp_workspace(files: &[(&str, &str)]) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("mesh-mcp.toml"),
        "[workspace]\nname = \"t\"\nversion = \"1.0.0\"\nroots = [\".\"]\n\n[engines.contracts]\nenabled = true\n",
    )
    .expect("config");
    for (name, body) in files {
        std::fs::write(dir.path().join(name), body).expect("file");
    }
    let root = dunce::canonicalize(dir.path()).expect("canonicalize");
    let rel = root.to_string_lossy().to_string();
    let state = state_for_abs(&rel);
    (dir, state)
}

fn state_for_abs(dir: &str) -> Arc<AppState> {
    let dir = Path::new(dir);
    let config = Config::load_from_file(&dir.join("mesh-mcp.toml")).expect("config");
    let roots = expand_roots(
        &config.workspace.roots,
        dir,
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
    state
}

/// Go constructor anchoring is an inference: `Flush` is never called by `Run`,
/// yet a site in `NewConsumer` is anchored on every field-using method of the
/// struct. A chain through such a root must not read `exact`.
#[tokio::test]
async fn go_constructor_anchored_chain_is_heuristic() {
    let consumer = r#"package main

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
	pub    *Publisher
}

func NewConsumer(brokers []string, pub *Publisher) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: "topic.in", GroupID: "g"})
	return &Consumer{reader: r, pub: pub}
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		if _, err := c.reader.ReadMessage(ctx); err != nil {
			return err
		}
	}
}

func (c *Consumer) Flush(ctx context.Context) error {
	return c.pub.Publish(ctx, "x")
}
"#;
    let publisher = r#"package main

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type Publisher struct {
	writer *kafka.Writer
}

func NewPublisher(addr string) *Publisher {
	return &Publisher{writer: &kafka.Writer{Addr: kafka.TCP(addr), Topic: "topic.out"}}
}

func (p *Publisher) Publish(ctx context.Context, id string) error {
	return p.writer.WriteMessages(ctx, kafka.Message{Key: []byte(id)})
}
"#;
    let (_dir, state) = temp_workspace(&[
        ("go.mod", "module example.com/t\n\ngo 1.22\n"),
        ("consumer.go", consumer),
        ("publisher.go", publisher),
    ]);
    let text = call(&state, "trace_flow", json!({ "target": "topic.in" })).await;
    let flush_hop = text
        .split("\n### Hop ")
        .find(|h| h.contains("Consumer.Flush"))
        .unwrap_or_else(|| panic!("the anchored chain is still shown\n{text}"));
    assert!(flush_hop.contains("chain heuristic"), "{flush_hop}");
    assert!(!flush_hop.contains("; chain exact"), "{flush_hop}");
}

#[tokio::test]
async fn bounds_have_maxima_are_clamped_and_fail_cleanly() {
    let tools = ToolRegistry::list_tools();
    let schema = tools
        .as_array()
        .and_then(|t| t.iter().find(|t| t["name"] == "trace_flow"))
        .map(|t| t["inputSchema"]["properties"].clone())
        .expect("trace_flow listed");
    assert_eq!(
        schema["event_depth"]["maximum"].as_f64(),
        Some(5.0),
        "{schema}"
    );
    assert_eq!(
        schema["call_depth"]["maximum"].as_f64(),
        Some(12.0),
        "{schema}"
    );
    assert_eq!(
        schema["fan_out"]["maximum"].as_f64(),
        Some(50.0),
        "{schema}"
    );
    let state = state_for("examples/eda/layered-ts");
    let clamped = call(
        &state,
        "trace_flow",
        json!({ "target": "order.requested", "event_depth": 13, "call_depth": 300, "fan_out": 51 }),
    )
    .await;
    assert!(
        clamped.contains("Bounds (clamped): event_depth 5, call_depth 12, fan_out 50."),
        "{clamped}"
    );
    for bad in [json!(-1), json!(2.5), json!("3")] {
        let res = ToolRegistry::call_tool(
            "trace_flow",
            json!({ "target": "order.requested", "event_depth": bad }),
            state.clone(),
        )
        .await
        .expect("tool call");
        let text = res["content"][0]["text"].as_str().unwrap_or_default();
        assert_eq!(res["isError"], json!(true), "{bad}: {text}");
        assert!(
            text.contains("`event_depth` must be a whole number from 1 to 5"),
            "{text}"
        );
        assert!(!text.contains("u8") && !text.contains("u32"), "{text}");
    }
}

// ---- 9.0 T19: services named in every step, same-file guesses collapsed ----

/// One root per `(root, files)`; the config declares a `publish` producer call and a
/// `subscribe('queue', ['key', ...], handler)` consumer pattern, the shape of a project that talks to
/// its broker through its own wrapper.
fn rooted_workspace(roots: &[(&str, &[(&str, &str)])]) -> (tempfile::TempDir, Arc<AppState>) {
    rooted_workspace_with(roots, "")
}

/// [`rooted_workspace`] with extra `[workspace]` keys (ex: `http_prefix`) written after `roots`.
fn rooted_workspace_with(
    roots: &[(&str, &[(&str, &str)])],
    workspace: &str,
) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let names: Vec<String> = roots.iter().map(|(r, _)| format!("\"{r}\"")).collect();
    let mut config = format!(
        "[workspace]\nname = \"t\"\nversion = \"1.0.0\"\nroots = [{}]\n{workspace}\n[engines.contracts]\nenabled = true\n",
        names.join(", ")
    );
    config.push_str(
        "\n[[engines.contracts.producer_calls]]\nname = \"bus-publish\"\ncallee = \"publish\"\n",
    );
    for (n, position) in ["", "(?:'[^']+',\\s*){1}", "(?:'[^']+',\\s*){2}"]
        .iter()
        .enumerate()
    {
        config.push_str(&format!(
            "\n[[engines.contracts.patterns]]\nname = \"sub-{n}\"\nkind = \"topic_consumer\"\nfile_pattern = \"*.ts\"\nregex = '''subscribe\\(\\s*'[^']+',\\s*\\[\\s*{position}'([^']+)\\''''\ntarget_group = 1\n"
        ));
    }
    std::fs::write(dir.path().join("mesh-mcp.toml"), config).expect("config");
    for (root, files) in roots {
        std::fs::create_dir_all(dir.path().join(root)).expect("root");
        for (name, body) in *files {
            std::fs::write(dir.path().join(root).join(name), body).expect("file");
        }
    }
    let root = dunce::canonicalize(dir.path()).expect("canonicalize");
    let state = state_for_abs(&root.to_string_lossy());
    (dir, state)
}

/// Two services whose `main.ts` both appear in one chain: every step names its service (9.0 T19 D2).
#[tokio::test]
async fn trace_flow_names_the_service_of_every_step() {
    let (_dir, state) = rooted_workspace(&[
        (
            "paiement",
            &[(
                "main.ts",
                "subscribe('q', ['in.topic'], onIn);\nfunction onIn() {\n  publish('mid.topic', 1);\n}\n",
            )],
        ),
        (
            "commandes",
            &[(
                "main.ts",
                "subscribe('q', ['mid.topic'], onMid);\nfunction onMid() {\n  publish('out.topic', 1);\n}\n",
            )],
        ),
    ]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    assert!(
        text.contains("consume `in.topic` at `paiement main.ts:1`"),
        "{text}"
    );
    assert!(
        text.contains("produce `mid.topic` at `paiement main.ts:3`"),
        "{text}"
    );
    assert!(
        text.contains("consume `mid.topic` at `commandes main.ts:1`"),
        "{text}"
    );
    assert!(
        !text.contains("at `main.ts:"),
        "a step without its service:\n{text}"
    );
}

/// One root: nothing to disambiguate, the step format is unchanged.
#[tokio::test]
async fn trace_flow_single_root_keeps_the_plain_location() {
    let (_dir, state) = rooted_workspace(&[(
        "svc",
        &[(
            "main.ts",
            "subscribe('q', ['in.topic'], onIn);\nfunction onIn() {\n  publish('mid.topic', 1);\n}\n",
        )],
    )]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    assert!(text.contains("consume `in.topic` at `main.ts:1`"), "{text}");
    // No group in this answer: the legend of the grouped blocks is not printed.
    assert!(!text.contains("same-file guess"), "{text}");
}

/// `analyze_impact` on a concrete subject lists the consumer of the wildcard that covers it, marked
/// `wildcard kitchen.*` and `heuristic` (9.0 T19 D1); the "No consumer" note does not fire, and a
/// subscription that does not cover the subject stays out.
#[tokio::test]
async fn analyze_impact_lists_the_wildcard_consumer_of_a_concrete_subject() {
    let (_dir, state) = rooted_workspace(&[
        ("kitchen", &[("main.ts", "publish('kitchen.accepted', 1);\n")]),
        (
            "dispatch",
            &[(
                "main.ts",
                "subscribe('q', ['kitchen.*'], onKitchen);\nsubscribe('q', ['orders.*'], onOrders);\n",
            )],
        ),
    ]);
    let text = call(
        &state,
        "analyze_impact",
        json!({ "target": "kitchen.accepted" }),
    )
    .await;
    let row = text
        .lines()
        .find(|l| l.contains("| consumer |"))
        .unwrap_or_else(|| panic!("a consumer row\n{text}"));
    assert!(row.contains("| `dispatch` |"), "{row}");
    assert!(row.contains("`main.ts:1`"), "{row}");
    assert!(row.contains("| heuristic |"), "{row}");
    assert!(row.contains("`wildcard kitchen.*`"), "{row}");
    assert!(!text.contains("No consumer statically resolved"), "{text}");
    assert!(text.contains("row(s) are linked by a wildcard"), "{text}");
    assert!(!text.contains("orders.*"), "{text}");
    // The same subscription is an entry of trace_flow on the subject.
    let trace = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "kitchen.accepted" }),
        )
        .await,
    );
    assert!(trace.contains("at `dispatch main.ts:1`"), "{trace}");
}

/// 98b: a wildcard consumer row keeps its handler beside the wildcard.
#[tokio::test]
async fn a_wildcard_consumer_row_names_its_enclosing_callable() {
    let (_dir, state) = rooted_workspace(&[
        (
            "kitchen",
            &[("main.ts", "publish('kitchen.accepted', 1);\n")],
        ),
        (
            "dispatch",
            &[(
                "main.ts",
                "function wire() {\n  subscribe('q', ['kitchen.*'], onKitchen);\n}\n",
            )],
        ),
    ]);
    let text = call(
        &state,
        "analyze_impact",
        json!({ "target": "kitchen.accepted" }),
    )
    .await;
    let row = text
        .lines()
        .find(|l| l.contains("| consumer |"))
        .unwrap_or_else(|| panic!("a consumer row\n{text}"));
    assert!(row.contains("`wildcard kitchen.*`, in `wire`"), "{row}");
}

/// The legacy same-file rule links a consume site to every publish of its file. A handler that
/// switches on the message type has no call path to any of them: the guesses are ONE block per consume
/// site, each publish under its own hop id, nothing dropped (9.0 T19 D3).
const SWITCH_HANDLER: &str = "subscribe('q', ['in.topic', 'x.three'], onEvent);
function onEvent(e) {
  switch (e.type) {
    case 'a': publish('x.one', e); break;
    case 'b': publish('x.two', e); break;
    case 'c': publish('x.three', e); break;
  }
}
";

/// A consumer inside the callable that publishes: a resolved call path, so a hop of its own.
const CALL_PATH: &str = "function setup() {
  subscribe('q', ['x.two'], h);
  publish('z.out', 1);
  publish('z.two', 2);
}
";

#[tokio::test]
async fn same_file_guesses_are_one_block_per_consume_site() {
    let (_dir, state) = rooted_workspace(&[
        ("hub", &[("main.ts", SWITCH_HANDLER)]),
        ("tail", &[("main.ts", CALL_PATH)]),
    ]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    assert!(
        text.contains(
            "### Hop 1-3 (level 1, heuristic; chain heuristic) - same file, no call path"
        ),
        "{text}"
    );
    assert!(
        text.contains("consume `in.topic` at `hub main.ts:1` [heuristic], then in this file it MAY publish (same-file guess, no call path): 3 publish site(s)"),
        "{text}"
    );
    // Every publish keeps its hop id, its line and what follows it.
    assert!(
        text.contains(
            "- 1 produce `x.one` at `hub main.ts:4`: no consumer statically resolved (chain end)"
        ),
        "{text}"
    );
    assert!(
        text.contains("- 2 produce `x.two` at `hub main.ts:5`: continues in hop 2.1"),
        "{text}"
    );
    assert!(
        text.contains("- 3 produce `x.three` at `hub main.ts:6`: continues in hop 3.1-3.3"),
        "{text}"
    );
    // The second level is a group too; its topics were all expanded before, at the sites of block 1-3:
    // one line names that block (ticket 64: `a_block_of_already_traced_sites_...`).
    assert!(text.contains("### Hop 3.1-3.3 (level 2"), "{text}");
    assert!(
        text.contains("3 publish site(s), the same sites as the block `Hop 1-3` (`offset: 0`), every one `already traced`\n"),
        "{text}"
    );
    // The members are not printed a second time as hops of their own.
    assert!(!text.contains("### Hop 1 ("), "{text}");
    assert!(!text.contains("### Hop 2 ("), "{text}");
    // A hop with a real call path keeps the plain format and its own number.
    assert!(
        text.contains("### Hop 2.1 (level 2, heuristic; chain heuristic)\n1. consume `x.two` at `tail main.ts:2`"),
        "{text}"
    );
    assert!(
        text.contains("2. produce `z.out` at `tail main.ts:3`"),
        "{text}"
    );
    // Two hops of the same consume site, both with a call path: two hops, not a group.
    assert!(
        text.contains("### Hop 2.2 (level 2, heuristic; chain heuristic)\n1. consume `x.two` at `tail main.ts:2`"),
        "{text}"
    );
    assert!(
        text.contains("2. produce `z.two` at `tail main.ts:4`"),
        "{text}"
    );
    assert!(text.contains("continues in hop 2.1, 2.2"), "{text}");
    assert!(text.contains("Hops: 8;"), "{text}");
    // A page that starts inside the group still shows the group.
    let mid = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "offset": 1 }),
    )
    .await;
    assert!(mid.contains("### Hop 1-3 "), "{mid}");
}

#[tokio::test]
async fn the_group_says_what_fan_out_cut() {
    let (_dir, state) = rooted_workspace(&[("hub", &[("main.ts", SWITCH_HANDLER)])]);
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "fan_out": 2 }),
    )
    .await;
    assert!(
        text.contains("2 publish site(s), +1 more not followed (fan_out 2)"),
        "{text}"
    );
}

#[tokio::test]
async fn reverse_same_file_guesses_are_one_block_too() {
    let (_dir, state) = rooted_workspace(&[("hub", &[("main.ts", SWITCH_HANDLER)])]);
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "x.one", "direction": "reverse" }),
    )
    .await;
    assert!(
        text.contains("then in this file it MAY be reached from (same-file guess, no call path): 2 consumer site(s)"),
        "{text}"
    );
}

/// Files at nested paths under one root (`roots = ["."]`), default config.
fn nested_workspace(files: &[(&str, &str)]) -> (tempfile::TempDir, Arc<AppState>) {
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
    let state = state_for_abs(&root.to_string_lossy());
    (dir, state)
}

const NATS_PUB: &str = "import { connect } from 'nats';
export async function np() {
  const nc = await connect({ servers: 'x' });
  nc.publish('kitchen.accepted', '1');
  nc.publish('orders.created', '1');
}
";

/// H1: a Kafka subscription written `kitchen.*` is a literal name, not a subject wildcard.
#[tokio::test]
async fn a_kafka_pattern_subscription_is_not_a_wildcard_consumer() {
    let (_dir, state) = nested_workspace(&[
        (
            "kcons/main.ts",
            "import { Kafka } from 'kafkajs';
const kafka = new Kafka({ clientId: 'k', brokers: ['x:9092'] });
const consumer = kafka.consumer({ groupId: 'g' });
export async function kc() {
  await consumer.subscribe({ topic: 'kitchen.*' });
}
",
        ),
        ("npub/main.ts", NATS_PUB),
    ]);
    let text = call(
        &state,
        "analyze_impact",
        json!({ "target": "kitchen.accepted" }),
    )
    .await;
    assert!(!text.contains("| consumer |"), "{text}");
    assert!(text.contains("No consumer statically resolved"), "{text}");
}

/// H2: a wildcard target needs no site registered under it, and a subject nobody registers is heard
/// by the wildcard that covers it (`analyze_impact` and `trace_flow` both).
#[tokio::test]
async fn wildcards_apply_when_no_site_is_registered_on_the_target() {
    let (_dir, state) = nested_workspace(&[("pub/main.ts", NATS_PUB)]);
    for target in ["kitchen.*", "kitchen.>"] {
        let text = call(&state, "analyze_impact", json!({ "target": target })).await;
        let rows: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("| producer |"))
            .collect();
        assert_eq!(rows.len(), 1, "{target}\n{text}");
        assert!(rows[0].contains("`wildcard kitchen.accepted`"), "{text}");
        assert!(!text.contains("orders.created"), "{text}");
        assert!(text.contains("No consumer statically resolved"), "{text}");
        assert!(!text.contains("No producer statically resolved"), "{text}");
    }
    let (_dir, state) = nested_workspace(&[(
        "decoy/main.ts",
        "import { connect } from 'nats';
export async function decoy() {
  const nc = await connect({ servers: 'x' });
  nc.subscribe('kitchen.accepted.*');
  nc.subscribe('payments.*');
}
",
    )]);
    let text = call(
        &state,
        "analyze_impact",
        json!({ "target": "payments.refunded" }),
    )
    .await;
    let row = text
        .lines()
        .find(|l| l.contains("| consumer |"))
        .unwrap_or_else(|| panic!("a consumer row\n{text}"));
    assert!(row.contains("`wildcard payments.*`"), "{row}");
    assert!(!text.contains("kitchen.accepted.*"), "{text}");
    let trace = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "payments.refunded" }),
        )
        .await,
    );
    assert!(!trace.contains("No entry matched"), "{trace}");
    assert!(
        trace.contains(
            "consume `payments.* (covers payments.refunded)` at `decoy/main.ts:2` [heuristic]"
        ),
        "{trace}"
    );
}

/// M1: the wildcard key of the Via cell goes through the topic gate (a credential-shaped name prints
/// as the redaction marker); the name of a plain topic is kept.
#[tokio::test]
async fn the_via_key_goes_through_the_topic_gate() {
    let (_dir, state) = nested_workspace(&[
        (
            "sec/main.ts",
            "import { connect } from 'nats';
export async function sec() {
  const nc = await connect({ servers: 'x' });
  nc.subscribe('api_key_zq7731.*');
  nc.subscribe('kitchen.*');
}
",
        ),
        (
            "pub/main.ts",
            "import { connect } from 'nats';
export async function pub() {
  const nc = await connect({ servers: 'x' });
  nc.publish('kitchen.accepted', '1');
  nc.publish('api_key_zq7731.accepted', '1');
}
",
        ),
    ]);
    let via_cells = |text: &str| -> Vec<String> {
        text.lines()
            .filter(|l| l.starts_with("| ") && l.contains("| consumer |"))
            .filter_map(|l| l.trim_end().trim_end_matches('|').rsplit(" | ").next())
            .map(|c| c.trim().to_string())
            .collect()
    };
    let plain = call(
        &state,
        "analyze_impact",
        json!({ "target": "kitchen.accepted" }),
    )
    .await;
    assert_eq!(
        via_cells(&plain),
        vec!["`wildcard kitchen.*`, in `sec`"],
        "{plain}"
    );
    let secret = call(
        &state,
        "analyze_impact",
        json!({ "target": "api_key_zq7731.accepted" }),
    )
    .await;
    let cells = via_cells(&secret);
    assert_eq!(cells.len(), 1, "{secret}");
    assert!(!cells[0].contains("zq7731"), "{}", cells[0]);
    assert!(cells[0].starts_with("`wildcard "), "{}", cells[0]);
}

/// L5: inside a hop, a concrete subject next to the wildcard that covers it does not claim "no
/// consumer" while that wildcard's consumer is expanded.
#[tokio::test]
async fn a_concrete_topic_next_to_its_covering_wildcard_is_not_a_chain_end() {
    let (_dir, state) = rooted_workspace(&[
        (
            "hub",
            &[(
                "main.ts",
                "subscribe('q', ['in.topic'], onIn);\nfunction onIn() {\n  publish('kitchen.accepted', 1);\n}\n",
            )],
        ),
        (
            "kitchen",
            &[(
                "main.ts",
                "subscribe('q', ['kitchen.*'], onKitchen);\nfunction onKitchen() {\n  publish('done.topic', 1);\n}\n",
            )],
        ),
    ]);
    let text = call(&state, "trace_flow", json!({ "target": "in.topic" })).await;
    assert!(
        text.contains("no direct consumer (covered by `kitchen.*`)"),
        "{text}"
    );
    assert!(
        !text.contains("`kitchen.accepted`: no consumer statically resolved"),
        "{text}"
    );
}

/// M3: a page that starts between the members of a group says which of its hops are printed in the
/// block of an earlier page, and where that block is.
#[tokio::test]
async fn a_page_inside_a_group_names_the_block_of_an_earlier_page() {
    let (_dir, state) = rooted_workspace(&[
        ("hub", &[("main.ts", SWITCH_HANDLER)]),
        ("tail", &[("main.ts", CALL_PATH)]),
    ]);
    let page = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "offset": 2 }),
    )
    .await;
    assert!(
        page.contains("belong to a same-file block printed on an earlier page, not repeated here: 3 in the block `Hop 1-3` (`offset: 0`)"),
        "{page}"
    );
    assert!(!page.contains("### Hop 1-3"), "{page}");
    // The full sequence still has every hop: the first page prints the block with all members.
    let first = call(&state, "trace_flow", json!({ "target": "in.topic" })).await;
    assert!(first.contains("- 3 produce `x.three`"), "{first}");
    assert!(!first.contains("not repeated here"), "{first}");
}

// ---- 9.0 compact page: a file table, sequences printed once, every place kept ----

/// A consumer inside the callable that publishes: one hop with a resolved call path.
fn relay(consumed: &str, published: &str) -> String {
    format!(
        "function setup() {{\n  subscribe('q', ['{consumed}'], h);\n  publish('{published}', 1);\n}}\n"
    )
}

/// Three services with the same steps and a fourth that differs in what it publishes.
fn three_copies_and_a_decoy() -> (tempfile::TempDir, Arc<AppState>) {
    let same = relay("in.topic", "out.topic");
    let other = relay("in.topic", "other.topic");
    rooted_workspace(&[
        ("a", &[("main.ts", &same)]),
        ("b", &[("main.ts", &same)]),
        ("c", &[("main.ts", &same)]),
        ("d", &[("main.ts", &other)]),
    ])
}

#[tokio::test]
async fn hops_with_the_same_steps_print_them_once_and_keep_every_place() {
    let (_dir, state) = three_copies_and_a_decoy();
    let text = call(&state, "trace_flow", json!({ "target": "in.topic" })).await;
    // Every file once, numbered in trace order, the service in front of the path.
    assert!(
        text.contains("Files:\nF1 a main.ts\nF2 b main.ts\nF3 c main.ts\nF4 d main.ts\n"),
        "{text}"
    );
    // The first hop of the sequence prints its steps.
    assert!(
        text.contains(" S1\n1. consume `in.topic` at F1:2, in `setup` (F1:1) ["),
        "{text}"
    );
    assert!(text.contains("2. produce `out.topic` at F1:3 ["), "{text}");
    // The copies print their places, in step order, and what follows.
    assert!(
        text.contains("= S1: F2:2 (in F2:1) | F2:3 -> already traced\n"),
        "{text}"
    );
    assert!(
        text.contains("= S1: F3:2 (in F3:1) | F3:3 -> already traced\n"),
        "{text}"
    );
    // What the first hop says of the topic is said once, in full.
    assert_eq!(
        text.matches("no consumer statically resolved").count(),
        2,
        "{text}"
    );
    assert_eq!(text.matches(" = S1:").count(), 2, "{text}");
    assert!(
        text.contains("`= S<n>`"),
        "the legend of the copies is printed\n{text}"
    );
    // The decoy publishes another topic: its own steps, never a copy of S1.
    assert!(
        text.contains("1. consume `in.topic` at F4:2, in `setup` (F4:1) ["),
        "{text}"
    );
    assert!(
        text.contains("2. produce `other.topic` at F4:3 ["),
        "{text}"
    );
    assert!(!text.contains("F4:2 (in F4:1)"), "{text}");
    // No place is dropped: both lines of the four files are on the page.
    for f in 1..=4 {
        for line in [2, 3] {
            assert!(
                text.contains(&format!("F{f}:{line}")),
                "F{f}:{line}\n{text}"
            );
        }
    }
}

#[tokio::test]
async fn a_page_numbers_files_like_the_first_page_and_lists_only_its_own() {
    let (_dir, state) = three_copies_and_a_decoy();
    let page = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "offset": 1 }),
    )
    .await;
    // Hop 2 starts the page: its sequence is printed again there, with the first page's tags.
    assert!(page.contains("### Hop 2 (level 1,"), "{page}");
    assert!(
        page.contains("1. consume `in.topic` at F2:2, in `setup` (F2:1) ["),
        "{page}"
    );
    assert!(page.contains("\nF2 b main.ts\n"), "{page}");
    assert!(!page.contains("F1 a main.ts"), "{page}");
    assert!(!page.contains("F1:"), "{page}");
}

/// A bound that cut the walk is said in the notes and on the hop that carries it; a copy of that hop
/// says what the engine says of its topic (`already traced`), never "no consumer" for a cut.
#[tokio::test]
async fn a_cut_is_never_printed_as_a_chain_end() {
    let relayed = relay("in.topic", "mid.topic");
    let next = relay("mid.topic", "end.topic");
    let (_dir, state) = rooted_workspace(&[
        ("a", &[("main.ts", &relayed)]),
        ("b", &[("main.ts", &relayed)]),
        ("z", &[("main.ts", &next)]),
    ]);
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "event_depth": 1 }),
    )
    .await;
    assert!(
        text.contains("**Depth limit reached** (event_depth 1): 1 consumer(s) were not expanded: `consume:mid.topic` (F3:2). Repeat with `event_depth: 2`."),
        "{text}"
    );
    assert!(
        text.contains(
            "-> `mid.topic`: **Depth limit reached**: 1 consumer(s) not expanded (event_depth 1)\n"
        ),
        "{text}"
    );
    assert!(
        text.contains("Hop 2 (level 1, heuristic; chain heuristic) = S1: F2:2 (in F2:1) | F2:3 -> already traced\n"),
        "{text}"
    );
    assert!(!text.contains("no consumer statically resolved"), "{text}");
}

/// Two controllers whose classes, methods and published topic are the same: only the route differs.
/// The route is part of what a hop IS, so the second hop is not a copy of the first.
#[tokio::test]
async fn hops_that_differ_only_by_route_are_not_copies() {
    let ctrl = |path: &str| {
        format!(
            "import {{ Controller, Post }} from '@nestjs/common';\n@Controller('{path}')\nclass C {{\n  @Post()\n  create() {{\n    publish('audit.created', 1);\n  }}\n}}\n"
        )
    };
    let (orders, users) = (ctrl("orders"), ctrl("users"));
    let (_dir, state) = rooted_workspace(&[
        ("orders", &[("ctrl.ts", &orders)]),
        ("users", &[("ctrl.ts", &users)]),
    ]);
    let text = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "audit.created", "direction": "reverse" }),
        )
        .await,
    );
    assert!(text.contains("route `POST /orders`"), "{text}");
    assert!(text.contains("route `POST /users`"), "{text}");
    assert!(!text.contains(" = S"), "{text}");
}

/// Two roots with the same `POST /items` controller, both publishing `audit.created`.
fn prefixed_items(workspace: &str) -> (tempfile::TempDir, Arc<AppState>) {
    let ctrl = "import { Controller, Post } from '@nestjs/common';\n@Controller('items')\nclass C {\n  @Post()\n  create() {\n    publish('audit.created', 1);\n  }\n}\n";
    rooted_workspace_with(
        &[
            ("alpha", &[("ctrl.ts", ctrl)]),
            ("beta", &[("ctrl.ts", ctrl)]),
        ],
        workspace,
    )
}

async fn items_flow(state: &Arc<AppState>, args: Value) -> String {
    common::plain(&call(state, "trace_flow", args).await)
}

/// The route of every hop is printed with the root's `http_prefix`, as `analyze_impact` prints it.
#[tokio::test]
async fn trace_flow_prints_routes_with_the_global_prefix() {
    let (_dir, state) = prefixed_items("http_prefix = \"/api\"\n");
    let rev = json!({ "target": "audit.created", "direction": "reverse", "view": "hops" });
    let text = items_flow(&state, rev).await;
    // Both roots read the same prefix, so their hops are one sequence.
    assert!(text.contains("route `POST /api/items`"), "{text}");
    assert!(!text.contains("route `POST /items`"), "{text}");
    // The forward trace of the route, asked with or without the prefix, prints the same step.
    for target in ["POST /items", "POST /api/items"] {
        let text = items_flow(&state, json!({ "target": target })).await;
        // The header, the entry line and the step all spell the route the same way.
        assert!(
            text.contains("## Flow trace for `POST /api/items` (forward)"),
            "{target}\n{text}"
        );
        assert!(
            text.contains("*Entry: route `POST /api/items`, 2 entry site(s)"),
            "{target}\n{text}"
        );
        assert!(
            text.contains("route `POST /api/items` at"),
            "{target}\n{text}"
        );
        assert!(!text.contains("`POST /items`"), "{target}\n{text}");
    }
    // Same spelling as `analyze_impact` for the same node.
    let impact = call(&state, "analyze_impact", json!({ "target": "POST /items" })).await;
    assert!(impact.contains("POST /api/items"), "{impact}");
}

/// A per-root prefix applies to the routes of that root only, in the hops and in the places view.
#[tokio::test]
async fn trace_flow_prints_routes_with_the_per_root_prefix() {
    let (_dir, state) = prefixed_items(
        "http_prefix = \"/pkg\"\n[workspace.http_prefixes]\n\"alpha\" = \"/api/v1\"\n",
    );
    for view in ["hops", "places"] {
        let text = items_flow(
            &state,
            json!({ "target": "audit.created", "direction": "reverse", "view": view }),
        )
        .await;
        // Same class, method and topic in both roots: only the prefix tells the two apart.
        assert!(
            text.contains("route `POST /api/v1/items`"),
            "{view}\n{text}"
        );
        assert!(text.contains("route `POST /pkg/items`"), "{view}\n{text}");
        assert!(!text.contains("route `POST /items`"), "{view}\n{text}");
        assert!(!text.contains(" = S"), "{view}\n{text}");
    }
    // Entry sites that spell the route differently: the header keeps the target as asked.
    let text = items_flow(&state, json!({ "target": "POST /items", "view": "places" })).await;
    assert!(
        text.contains("## Flow trace for `POST /items` (forward)"),
        "{text}"
    );
    assert!(text.contains("route `POST /api/v1/items` at"), "{text}");
    assert!(text.contains("route `POST /pkg/items` at"), "{text}");
    // An empty per-root prefix switches the workspace one off for that root.
    let (_dir, state) =
        prefixed_items("http_prefix = \"/pkg\"\n[workspace.http_prefixes]\n\"alpha\" = \"\"\n");
    let args = json!({ "target": "audit.created", "direction": "reverse", "view": "places" });
    let text = items_flow(&state, args).await;
    assert!(text.contains("route `POST /items`"), "{text}");
    assert!(text.contains("route `POST /pkg/items`"), "{text}");
}

/// No prefix applies: the header keeps the target as asked, even when the step spells the route
/// differently (a value-matched `GET /orders/42` against the declared `GET /orders/:id`).
#[tokio::test]
async fn trace_flow_header_keeps_the_typed_target_when_no_prefix_applies() {
    let ctrl = "import { Controller, Get } from '@nestjs/common';\n@Controller('orders')\nclass C {\n  @Get(':id')\n  show() {\n    publish('audit.read', 1);\n  }\n}\n";
    let (_dir, state) = rooted_workspace(&[("alpha", &[("ctrl.ts", ctrl)])]);
    for target in ["GET /orders/42", "get /orders/:id"] {
        let text = items_flow(&state, json!({ "target": target })).await;
        assert!(
            text.contains(&format!("## Flow trace for `{target}` (forward)")),
            "{target}\n{text}"
        );
        assert!(
            text.contains("route `GET /orders/:id` at"),
            "{target}\n{text}"
        );
    }
}

/// A `fan_out` that cuts entry sites leaves their spelling unknown: the header keeps the target.
#[tokio::test]
async fn trace_flow_header_keeps_the_typed_target_when_fan_out_cut_entries() {
    let (_dir, state) = prefixed_items("http_prefix = \"/api\"\n");
    let args = json!({ "target": "POST /items", "fan_out": 1 });
    let text = items_flow(&state, args).await;
    assert!(text.contains("+1 more not followed, fan_out"), "{text}");
    assert!(
        text.contains("## Flow trace for `POST /items` (forward)"),
        "{text}"
    );
}

/// Negative control: no prefix configured, the route is printed as declared.
#[tokio::test]
async fn trace_flow_without_a_prefix_prints_the_declared_route() {
    let (_dir, state) = prefixed_items("");
    for view in ["hops", "places"] {
        let args = json!({ "target": "audit.created", "direction": "reverse", "view": view });
        let text = items_flow(&state, args).await;
        assert!(text.contains("route `POST /items`"), "{view}\n{text}");
        assert!(!text.contains("/api"), "{view}\n{text}");
    }
}

#[test]
fn plain_leaves_names_and_table_lines_alone_and_refuses_an_unknown_tag() {
    let text = "Files:\nF1 src/a.ts\nF2 odd/F1:20.ts\nconsume `cache:F1:20` at F1:7, in `my F1:9`\ncache:F1:20 F1:3\n";
    let out = common::plain(text);
    assert!(out.contains("F2 odd/F1:20.ts\n"), "{out}");
    assert!(
        out.contains("consume `cache:F1:20` at `src/a.ts:7`, in `my F1:9`"),
        "{out}"
    );
    assert!(out.contains("cache:F1:20 `src/a.ts:3`"), "{out}");
    let bad = std::panic::catch_unwind(|| common::plain("Files:\nF1 src/a.ts\nat F4:2\n"));
    assert!(bad.is_err(), "a tag the table does not know must panic");
}

/// A block is never split: one that alone is longer than a page is printed whole and says so; a block
/// that fits says nothing.
#[tokio::test]
async fn a_block_bigger_than_the_page_is_announced() {
    let long = "x".repeat(60);
    let mut handler = String::from(
        "subscribe('q', ['in.topic'], onEvent);\nfunction onEvent(e) {\n  switch (e.type) {\n",
    );
    for i in 0..50 {
        handler.push_str(&format!(
            "    case '{i}': publish('{long}.{i:02}', e); break;\n"
        ));
    }
    handler.push_str("  }\n}\n");
    let (_dir, state) = rooted_workspace(&[("hub", &[("main.ts", &handler)])]);
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "fan_out": 50 }),
    )
    .await;
    assert!(text.len() > 5000, "{}", text.len());
    assert!(
        text.contains("*This block alone exceeds the page budget (5000 B): a block is never split, so it is printed whole.*"),
        "{text}"
    );
    assert!(
        text.contains("- 50 produce `"),
        "the whole block is there\n{text}"
    );
    let (_dir, small) = rooted_workspace(&[("hub", &[("main.ts", SWITCH_HANDLER)])]);
    let text = call(&small, "trace_flow", json!({ "target": "in.topic" })).await;
    assert!(!text.contains("exceeds the page budget"), "{text}");
}

/// One consume site whose handler publishes `n` topics with names of `pad` characters: one same-file block.
fn switch_workspace(n: usize, pad: usize) -> (tempfile::TempDir, Arc<AppState>) {
    let long = "x".repeat(pad);
    let mut handler = String::from(
        "subscribe('q', ['in.topic'], onEvent);\nfunction onEvent(e) {\n  switch (e.type) {\n",
    );
    for i in 0..n {
        handler.push_str(&format!(
            "    case '{i}': publish('{long}.{i:02}', e); break;\n"
        ));
    }
    handler.push_str("  }\n}\n");
    rooted_workspace(&[("hub", &[("main.ts", &handler)])])
}

/// The note says what is true: a block of about 3.7 KB on a first page that has a legend and notes
/// still makes a page under the budget, so it does not say it exceeds it.
#[tokio::test]
async fn a_block_that_fits_the_page_is_not_announced_as_too_big() {
    let (_dir, state) = switch_workspace(32, 40);
    let text = call(
        &state,
        "trace_flow",
        json!({ "target": "in.topic", "fan_out": 50 }),
    )
    .await;
    assert!(text.len() < 5000 && text.len() > 3000, "{}", text.len());
    assert!(!text.contains("exceeds the page budget"), "{text}");
}

// ---- ticket 64: a block of already traced sites points at the earlier block; the cut is the engine's ----

/// A second file whose handler publishes two topics the hub already expanded, at other sites.
const OTHER_SITES: &str = "subscribe('q', ['x.three'], onOther);
function onOther(e) {
  publish('x.one', e);
  publish('x.two', e);
}
";

#[tokio::test]
async fn a_block_of_already_traced_sites_names_the_earlier_block_instead_of_repeating_it() {
    let (_dir, state) = rooted_workspace(&[
        ("hub", &[("main.ts", SWITCH_HANDLER)]),
        ("other", &[("main.ts", OTHER_SITES)]),
    ]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    // The hub's own consume site lists the sites of block 1-3 again, every one already traced: one line.
    assert!(text.contains("### Hop 3.1-3.3 (level 2"), "{text}");
    assert!(
        text.contains("3 publish site(s), the same sites as the block `Hop 1-3` (`offset: 0`), every one `already traced`\n"),
        "{text}"
    );
    assert!(!text.contains("- 3.1 produce"), "{text}");
    assert!(!text.contains("- 3.3 produce"), "{text}");
    // The earlier block keeps the lines, with what each one led to.
    assert!(
        text.contains(
            "- 2 produce `x.two` at `hub main.ts:5`: no consumer statically resolved (chain end)\n"
        ) || text.contains("- 2 produce `x.two` at `hub main.ts:5`: continues in hop"),
        "{text}"
    );
    // Decoy: the other file's sites are not the hub's: its block is printed with its lines.
    assert!(
        text.contains("produce `x.one` at `other main.ts:3`: already traced\n"),
        "{text}"
    );
    assert!(
        text.contains("produce `x.two` at `other main.ts:4`: already traced\n"),
        "{text}"
    );
    // The legend says what the reference line means.
    assert!(
        text.contains("names that block instead of repeating them"),
        "{text}"
    );
}

/// The engine expands a topic at the first hop that reaches it breadth-first, and the page lists hops
/// depth-first: `shared.topic` is reached by `d` (level 2, listed last) before `e` (level 3, listed
/// first). `already traced` stays on `e`, the hop the engine cut, and `d` keeps the expansion.
#[tokio::test]
async fn already_traced_sits_on_the_hop_the_engine_cut_not_on_the_first_one_printed() {
    let (_dir, state) = rooted_workspace(&[
        ("a", &[("main.ts", &relay("in.topic", "a.topic"))]),
        ("b", &[("main.ts", &relay("in.topic", "b.topic"))]),
        ("c", &[("main.ts", &relay("a.topic", "mid.topic"))]),
        ("d", &[("main.ts", &relay("b.topic", "shared.topic"))]),
        ("e", &[("main.ts", &relay("mid.topic", "shared.topic"))]),
        ("f", &[("main.ts", &relay("shared.topic", "end.topic"))]),
    ]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    // The engine cut `e` (hop 1.1.1): it says so and names the hop below that reached the topic.
    assert!(
        text.contains("### Hop 1.1.1 (level 3, heuristic; chain heuristic)\n1. consume `mid.topic` at `e main.ts:2`, in `setup` (`e main.ts:1`) [heuristic]\n2. produce `shared.topic` at `e main.ts:3` [heuristic]\n-> `shared.topic`: already traced (first reached in hop 2.1, below)\n"),
        "{text}"
    );
    // `d` (hop 2.1) is the first hop of the topic for the engine: it carries the expansion.
    assert!(
        text.contains("2. produce `shared.topic` at `d main.ts:3` [heuristic]\n-> `shared.topic`: continues in hop 2.1.1\n"),
        "{text}"
    );
    // Only the cut hop says `already traced` (and the legend names it): nothing else does.
    assert_eq!(text.matches("already traced").count(), 2, "{text}");
}

/// A copy of a sequence says `already traced` where its own hop was cut, and only there: of three
/// hops with the same steps the first (the engine's first for the topic) carries the expansion.
#[tokio::test]
async fn copies_say_already_traced_only_where_their_own_hop_was_cut() {
    let (_dir, state) = rooted_workspace(&[
        ("a", &[("main.ts", &relay("in.topic", "out.topic"))]),
        ("b", &[("main.ts", &relay("in.topic", "out.topic"))]),
        ("c", &[("main.ts", &relay("out.topic", "end.topic"))]),
    ]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    assert!(
        text.contains("-> `out.topic`: continues in hop 1.1\n"),
        "{text}"
    );
    assert!(
        text.contains("Hop 2 (level 1, heuristic; chain heuristic) = S1: `b main.ts:2` (in `b main.ts:1`) | `b main.ts:3` -> already traced\n"),
        "{text}"
    );
    assert_eq!(text.matches("already traced").count(), 2, "{text}");
}

/// A block a `fan_out` cut touched keeps its own lines and its cut: the reference line has no room
/// for "+K more not followed".
#[tokio::test]
async fn a_block_cut_by_fan_out_is_never_shortened_to_a_reference() {
    let handler = SWITCH_HANDLER.replace("['in.topic', 'x.three']", "['in.topic', 'x.one']");
    let (_dir, state) = rooted_workspace(&[("hub", &[("main.ts", &handler)])]);
    let text = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "in.topic", "fan_out": 2 }),
        )
        .await,
    );
    assert!(text.contains("### Hop 1.1-1.2 (level 2"), "{text}");
    assert!(
        text.contains("- 1.1 produce `x.one` at `main.ts:4`: already traced\n"),
        "{text}"
    );
    assert!(!text.contains("the same sites as the block"), "{text}");
    // Hop 2 expanded `x.two`; it is printed in the block above, so nothing is "below".
    assert!(
        text.contains("- 1.2 produce `x.two` at `main.ts:5`: already traced\n"),
        "{text}"
    );
    assert_eq!(
        text.matches("+1 more not followed (fan_out 2)").count(),
        2,
        "{text}"
    );
}

/// The first hop to reach a topic carries its outcome whatever that is: here a chain end. The cut
/// hop points at it, and does not call it an expansion.
#[tokio::test]
async fn a_cut_points_at_the_first_hop_even_when_that_hop_is_a_chain_end() {
    let (_dir, state) = rooted_workspace(&[
        ("a", &[("main.ts", &relay("in.topic", "mid.topic"))]),
        ("b", &[("main.ts", &relay("in.topic", "dead.topic"))]),
        ("c", &[("main.ts", &relay("mid.topic", "dead.topic"))]),
    ]);
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "in.topic" })).await);
    assert!(
        text.contains("-> `dead.topic`: already traced (first reached in hop 2, below)\n"),
        "{text}"
    );
    assert!(
        text.contains("-> `dead.topic`: no consumer statically resolved (chain end)\n"),
        "{text}"
    );
    assert!(!text.contains("expanded in hop"), "{text}");
}

/// A block folded into a reference keeps the pointer of a member whose first-reaching hop is listed
/// below it.
#[tokio::test]
async fn a_folded_block_keeps_the_pointers_of_its_members() {
    let handler = SWITCH_HANDLER.replace("['in.topic', 'x.three']", "['mid.topic', 'x.two']");
    let (_dir, state) = rooted_workspace(&[
        ("a", &[("main.ts", &relay("in.topic", "a.topic"))]),
        ("c", &[("main.ts", &relay("a.topic", "mid.topic"))]),
        ("hub", &[("main.ts", &handler)]),
        ("q", &[("main.ts", &relay("in.topic", "q.topic"))]),
        ("z", &[("main.ts", &relay("q.topic", "x.one"))]),
    ]);
    let text = common::plain(
        &call(
            &state,
            "trace_flow",
            json!({ "target": "in.topic", "event_depth": 5 }),
        )
        .await,
    );
    assert!(
        text.contains("3 publish site(s), the same sites as the block `Hop 1.1.1-1.1.3` (`offset: 2`), every one `already traced`; 1.1.2.1 (first reached in hop 2.1, below)\n"),
        "{text}"
    );
    // Decoy: the members that do not point anywhere add nothing to the line.
    assert!(!text.contains("1.1.2.2 (first"), "{text}");
    assert!(!text.contains("- 1.1.2.1 produce"), "{text}");
}

/// 40 routes reach one publish through the same three services: every hop repeats the services,
/// the places view lists each once.
fn many_entries_workspace() -> (tempfile::TempDir, Arc<AppState>) {
    let mut svc = String::from("import { Injectable } from '@nestjs/common';\n");
    svc.push_str("@Injectable()\nexport class LeafPublisher {\n  send() {\n    publish('audit.created', 1);\n  }\n}\n");
    // A second publisher nothing calls: its hop is a chain end, said on its place.
    svc.push_str(
        "export class LonelyPublisher {\n  fire() {\n    publish('audit.created', 2);\n  }\n}\n",
    );
    for (name, next, field) in [
        ("LowerService", "LeafPublisher", "leaf"),
        ("MiddleService", "LowerService", "lower"),
        ("UpperService", "MiddleService", "middle"),
    ] {
        svc.push_str(&format!(
            "@Injectable()\nexport class {name} {{\n  constructor(private readonly {field}: {next}) {{}}\n  run() {{\n    this.{field}.{}();\n  }}\n}}\n",
            if next == "LeafPublisher" { "send" } else { "run" }
        ));
    }
    let mut ctrl = String::from("import { Controller, Post } from '@nestjs/common';\nimport { UpperService } from './svc';\n");
    for i in 0..40 {
        ctrl.push_str(&format!(
            "@Controller('route{i:02}')\nexport class EntryNumber{i:02} {{\n  constructor(private readonly upper: UpperService) {{}}\n  @Post()\n  create() {{\n    this.upper.run();\n  }}\n}}\n"
        ));
    }
    rooted_workspace(&[("hub", &[("svc.ts", &svc), ("ctrl.ts", &ctrl)])])
}

/// Every page of a trace, following the `offset` its footer gives.
async fn all_pages(state: &Arc<AppState>, mut args: Value) -> Vec<String> {
    let mut pages = Vec::new();
    let mut offset = 0u64;
    loop {
        args["offset"] = json!(offset);
        let page = call(state, "trace_flow", args.clone()).await;
        let next = page
            .lines()
            .find(|l| l.starts_with("*More hops: ") || l.starts_with("*More places: "))
            .map(|l| {
                let tail = l.split("`offset: ").nth(1).expect("offset in footer");
                tail.split('`')
                    .next()
                    .expect("offset")
                    .parse::<u64>()
                    .expect("number")
            });
        pages.push(page);
        match next {
            Some(n) => {
                assert!(n > offset, "the footer must advance: {n} after {offset}");
                offset = n;
            }
            None => return pages,
        }
    }
}

/// The backticked names of the pages (steps, enclosing callables, topics), the one thing the two views
/// must agree on.
fn names(pages: &[String]) -> BTreeSet<String> {
    pages
        .iter()
        .flat_map(|p| {
            p.lines()
                .filter(|l| !l.starts_with('*') && !l.starts_with("F"))
        })
        .flat_map(|l| l.split('`').skip(1).step_by(2).map(str::to_string))
        .collect()
}

/// T96: a reverse trace of more than one page is printed as its distinct places, each once.
#[tokio::test]
async fn a_long_reverse_trace_defaults_to_the_places_view() {
    let (_dir, state) = many_entries_workspace();
    let base = json!({"target": "audit.created", "direction": "reverse", "fan_out": 50});
    let places = all_pages(&state, base.clone()).await;
    let mut hops_args = base.clone();
    hops_args["view"] = json!("hops");
    let hops = all_pages(&state, hops_args).await;
    assert!(hops.len() > 1, "the fixture must need several hop pages");
    let first = &places[0];
    assert!(
        first.contains("*Deduplicated view of 41 hops: each place is listed once"),
        "{first}"
    );
    assert!(first.contains("`view: \"hops\"`"), "{first}");
    assert!(!hops[0].contains("Deduplicated view"), "{}", hops[0]);
    // The shared services are one line each, naming the hops they sit in.
    let text = places.join("\n");
    for service in [
        "LeafPublisher.send",
        "LowerService.run",
        "MiddleService.run",
        "UpperService.run",
    ] {
        let lines = text
            .lines()
            .filter(|l| l.starts_with("- ") && l.contains(&format!("`{service}`")))
            .count();
        assert_eq!(lines, 1, "{service}\n{text}");
    }
    assert!(
        text.contains("- hop 1 (offset 0)")
            && text.contains("hops 1, 2, 3, 4, 5, +35 more (first at offset 0)"),
        "{text}"
    );
    let lonely = text
        .lines()
        .find(|l| l.starts_with("- produce `audit.created`") && l.contains("chain end"))
        .unwrap_or_else(|| panic!("no lonely publisher\n{text}"));
    assert!(
        lonely.contains("; **chain end** in some hops") && lonely.ends_with("- hop 41 (offset 40)"),
        "{lonely}"
    );
    assert!(
        !text
            .lines()
            .any(|l| l.contains("`LeafPublisher.send`") && l.contains("chain end")),
        "{text}"
    );
    // Every route, each once.
    for i in 0..40 {
        let route = format!("`POST /route{i:02}`");
        assert_eq!(text.matches(&route).count(), 1, "{route}\n{text}");
    }
    // What the hops name, the places name, and the places take fewer bytes.
    assert_eq!(names(&places), names(&hops));
    let bytes = |pages: &[String]| pages.iter().map(String::len).sum::<usize>();
    assert!(
        bytes(&places) < bytes(&hops),
        "{} vs {}",
        bytes(&places),
        bytes(&hops)
    );
    // The groups, the header lines and the first-page-only sections.
    for group in [
        "### Chain starts",
        "### Publishers",
        "### Intermediate callers",
    ] {
        assert!(text.contains(group), "{group}\n{text}");
    }
    assert!(
        first.contains("Hops: 41; weakest chain confidence:"),
        "{first}"
    );
    assert!(
        first.contains("Message-like calls the graph did not bind"),
        "{first}"
    );
    for later in &places[1..] {
        assert!(
            !later.contains("Message-like calls the graph did not bind"),
            "{later}"
        );
        assert!(
            later.contains("*Page of the places view of a trace of 41 hops"),
            "{later}"
        );
    }
    assert!(
        places.len() > 1 && places[0].contains("*More places: repeat the same call with `offset: ")
    );
    // Past the end: said, not empty.
    let past = call(
        &state,
        "trace_flow",
        json!({"target": "audit.created", "direction": "reverse", "fan_out": 50, "offset": 500}),
    )
    .await;
    assert!(past.contains("No places at `offset: 500`"), "{past}");
}

/// Negative control: a reverse trace that fits one page, and `view: hops`, keep the hop output.
#[tokio::test]
async fn a_short_reverse_trace_and_view_hops_keep_the_hop_output() {
    let state = state_for("examples/eda/layered-ts");
    let args = json!({"target": "stock.reserved", "direction": "reverse"});
    let default = call(&state, "trace_flow", args.clone()).await;
    let mut hops_args = args.clone();
    hops_args["view"] = json!("hops");
    assert_eq!(default, call(&state, "trace_flow", hops_args).await);
    assert!(default.contains("### Hop 1 "), "{default}");
    assert!(!default.contains("Deduplicated view"), "{default}");
    // Forward is hops by default, whatever its length; `places` is available there too.
    let (_dir, big) = many_entries_workspace();
    let fwd = call(&big, "trace_flow", json!({"target": "POST /route00"})).await;
    assert!(fwd.contains("### Hop 1 "), "{fwd}");
    let forced = call(
        &big,
        "trace_flow",
        json!({"target": "POST /route00", "view": "places"}),
    )
    .await;
    assert!(forced.contains("*Deduplicated view of 1 hops"), "{forced}");
    assert!(forced.contains("### Entry sites"), "{forced}");
    assert!(forced.contains("### Intermediate callees"), "{forced}");
    // Reverse and long, but asked for hops: today's output.
    let long = call(
        &big,
        "trace_flow",
        json!({"target": "audit.created", "direction": "reverse", "fan_out": 50, "view": "hops"}),
    )
    .await;
    assert!(
        long.contains("*Showing hops 1-")
            && long.contains("*More hops: repeat the same call with `offset: "),
        "{long}"
    );
}

/// T96 review: the places view says "covered by" where the hop view does, never "chain end", for a
/// concrete subject next to the wildcard that covers it. (Forward: the publish is linked to the
/// concrete topic and to the wildcard hub that hears it, in one hop.)
#[tokio::test]
async fn both_views_say_a_concrete_topic_is_covered_by_its_wildcard() {
    let (_dir, state) = rooted_workspace(&[
        (
            "hub",
            &[(
                "main.ts",
                "subscribe('q', ['in.topic'], onIn);\nfunction onIn() {\n  publish('kitchen.accepted', 1);\n}\n",
            )],
        ),
        (
            "kitchen",
            &[(
                "main.ts",
                "subscribe('q', ['kitchen.*'], onKitchen);\nfunction onKitchen() {\n  publish('done.topic', 1);\n}\n",
            )],
        ),
    ]);
    for view in ["hops", "places"] {
        let text = call(
            &state,
            "trace_flow",
            json!({ "target": "in.topic", "view": view }),
        )
        .await;
        assert!(
            text.contains("no direct consumer (covered by `kitchen.*`)"),
            "{view}\n{text}"
        );
        assert!(
            !text.contains("`kitchen.accepted`: no consumer statically resolved"),
            "{view}\n{text}"
        );
    }
}

/// T96 review: the depth bound says how many counterparts it left unexpanded, in the places view too.
#[tokio::test]
async fn the_places_view_counts_what_the_event_depth_left_unexpanded() {
    let (_dir, state) = rooted_workspace(&[
        (
            "hub",
            &[(
                "main.ts",
                "subscribe('q', ['in.topic'], onIn);\nfunction onIn() {\n  publish('mid.topic', 1);\n}\n",
            )],
        ),
        (
            "next",
            &[(
                "main.ts",
                "subscribe('q', ['mid.topic'], onMid);\nfunction onMid() {\n  publish('end.topic', 1);\n}\n",
            )],
        ),
    ]);
    let args = json!({ "target": "in.topic", "event_depth": 1, "view": "places" });
    let text = call(&state, "trace_flow", args).await;
    assert!(
        text.contains(
            "`mid.topic`: **Depth limit reached**: 1 consumer(s) not expanded (event_depth 1)"
        ),
        "{text}"
    );
}

// ---- 9.0 T98: a decorator-line consumer is attached to the decorated handler ----

const SIGNALS: &str = "export function OnSignal(_o: { name: string }) {
  return (_t: unknown, _k: string) => {};
}
";

const LEDGER: &str = "export class LedgerWriter {
  record(e: unknown) {
    this.bus.emit('LedgerRecorded', e);
  }
}
";

const TILL: &str = "import { OnSignal } from './signals';
import { LedgerWriter } from './ledger.writer';

export class TillService {
  constructor(private readonly writer: LedgerWriter) {}

  @OnSignal({ name: 'TillOpened' })
  async onTillOpened(e: unknown) {
    await this.writer.record(e);
  }

  @OnSignal({ name: 'TillClosed' })
  @Retry(3)
  // note
  async onTillClosed(e: unknown) {
    await this.writer.record(e);
  }

  @OnSignal({
    name: 'TillAudited' })
  async onTillAudited(e: unknown) {
    await this.writer.record(e);
  }

  @OnSignal({ name: 'TillSettled' })
  onTillSettled(e: unknown) {
    return e;
  }

  @OnSignal({ name: 'TillPinged' })
  ping = async (e: unknown) => {
    await this.writer.record(e);
  };
}

@OnSignal({ name: 'KioskBooted' })
export class Kiosk {
  constructor(private readonly writer: LedgerWriter) {}
  run() {
    this.writer.record(1);
  }
}
";

/// `@OnSignal` is an app decorator no built-in knows; the config pattern is the only thing that
/// sees it. The second consumer pattern matches the argument line of a multi-line decorator.
fn signal_workspace(files: &[(&str, &str)]) -> (tempfile::TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = r##"[workspace]
name = "t"
version = "1.0.0"
roots = ["."]

[engines.contracts]
enabled = true

[[engines.contracts.patterns]]
name = "on-signal"
kind = "topic_consumer"
file_pattern = "*.ts"
regex = '@OnSignal\(\s*\{\s*name:\s*\x27(\w+)\x27'
target_group = 1

[[engines.contracts.patterns]]
name = "on-signal-arg"
kind = "topic_consumer"
file_pattern = "*.ts"
regex = '^\s+name:\s*\x27(\w+)\x27\s*\}\)'
target_group = 1

[[engines.contracts.patterns]]
name = "on-signal-py"
kind = "topic_consumer"
file_pattern = "*.py"
regex = '@on_signal\(\x27(\w+)\x27\)'
target_group = 1

[[engines.contracts.patterns]]
name = "emit"
kind = "topic_producer"
file_pattern = "*.ts"
regex = '\.emit\(\x27(\w+)\x27'
target_group = 1
"##;
    std::fs::write(dir.path().join("mesh-mcp.toml"), config).expect("config");
    for (name, body) in files {
        std::fs::write(dir.path().join(name), body).expect("file");
    }
    let root = dunce::canonicalize(dir.path()).expect("canonicalize");
    let state = state_for_abs(&root.to_string_lossy());
    (dir, state)
}

#[tokio::test]
async fn a_decorator_line_consumer_is_attached_to_its_handler() {
    let (_dir, state) = signal_workspace(&[
        ("signals.ts", SIGNALS),
        ("till.service.ts", TILL),
        ("ledger.writer.ts", LEDGER),
    ]);
    for (topic, handler) in [
        ("TillOpened", "TillService.onTillOpened"),
        ("TillClosed", "TillService.onTillClosed"),
        ("TillAudited", "TillService.onTillAudited"),
        ("TillPinged", "TillService.ping"),
    ] {
        let text = common::plain(&call(&state, "trace_flow", json!({ "target": topic })).await);
        assert!(
            text.contains(&format!("in `{handler}`")),
            "{topic}:\n{text}"
        );
        assert!(
            text.contains("call `LedgerWriter.record`"),
            "{topic}:\n{text}"
        );
        assert!(
            text.contains("produce `LedgerRecorded`"),
            "{topic}:\n{text}"
        );
        assert!(
            !text.contains("same file, no call path"),
            "{topic}:\n{text}"
        );
    }
    // A class-level decorator decorates no method: the site stays unattached.
    let text = common::plain(&call(&state, "trace_flow", json!({ "target": "KioskBooted" })).await);
    assert!(text.contains("consume `KioskBooted`"), "{text}");
    assert!(!text.contains("in `Kiosk.run`"), "{text}");
}

/// 98b: the consumer row of `analyze_impact` names its handler, also when the handler reaches no
/// publish (so it is not a kept callable), and stays `—` for a class-level decorator.
#[tokio::test]
async fn analyze_impact_names_the_handler_of_a_decorator_consumer() {
    let (_dir, state) = signal_workspace(&[
        ("signals.ts", SIGNALS),
        ("till.service.ts", TILL),
        ("ledger.writer.ts", LEDGER),
    ]);
    for (topic, handler) in [
        ("TillOpened", "TillService.onTillOpened"),
        ("TillSettled", "TillService.onTillSettled"),
    ] {
        let text = common::plain(&call(&state, "analyze_impact", json!({ "target": topic })).await);
        let row = text
            .lines()
            .find(|l| l.contains("| consumer |"))
            .unwrap_or_else(|| panic!("{topic}: no consumer row\n{text}"));
        assert!(
            row.contains(&format!("`{handler}`")),
            "{topic}: {row}\n{text}"
        );
    }
    // A non-TypeScript consumer row names its enclosing callable too.
    let (_py_dir, py_state) = signal_workspace(&[(
        "tills.py",
        "@on_signal('TillVoided')\ndef void_till(e):\n    return e\n",
    )]);
    let text = common::plain(
        &call(
            &py_state,
            "analyze_impact",
            json!({ "target": "TillVoided" }),
        )
        .await,
    );
    let row = text
        .lines()
        .find(|l| l.contains("| consumer |"))
        .unwrap_or_else(|| panic!("no python consumer row\n{text}"));
    assert!(row.contains("`void_till`"), "{row}");
    let text =
        common::plain(&call(&state, "analyze_impact", json!({ "target": "KioskBooted" })).await);
    let row = text
        .lines()
        .find(|l| l.contains("| consumer |"))
        .unwrap_or_else(|| panic!("no consumer row\n{text}"));
    assert!(!row.contains("Kiosk.run"), "{row}");
}
