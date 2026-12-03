#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T28: Spring Cloud Stream, bean -> binding -> destination, through the indexer. The
//! fixtures are hand-written; every expected row is a literal.

use mesh_core::index_cache::PersistentIndexCache;
use mesh_core::{AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use mesh_server::WorkspaceIndexer;
use serde_json::json;
use std::path::{Path, PathBuf};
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
    let snap =
        WorkspaceIndexer::build_snapshot(&state.config, &state.allowed_roots, None, None, None);
    state.install_snapshot(snap);
    state
}

/// `(module/file, "pub" | "sub", topic, confidence)` of every Spring Cloud Stream site.
fn rows(state: &AppState) -> Vec<(String, &'static str, String, String)> {
    let snap = state.snapshot();
    let graph = &snap.contract_graph;
    let nodes: std::collections::HashMap<_, _> = graph.all_nodes().map(|n| (n.id, n)).collect();
    let mut out = Vec::new();
    for edge in graph.all_edges() {
        let (site, role) = match format!("{:?}", edge.kind).as_str() {
            "Produces" => (edge.from, "pub"),
            "Consumes" => (edge.to, "sub"),
            _ => continue,
        };
        let Some(node) = nodes.get(&site) else {
            continue;
        };
        if !node
            .signature
            .as_deref()
            .is_some_and(|s| s.starts_with("scs "))
        {
            continue;
        }
        let path: PathBuf = node.file_path.to_path_buf();
        let rel = path.strip_prefix(&snap.roots[0]).unwrap();
        let module = rel.components().next().unwrap().as_os_str();
        out.push((
            format!(
                "{}/{}",
                module.to_string_lossy(),
                path.file_name().unwrap().to_string_lossy()
            ),
            role,
            edge.metadata.as_deref().unwrap_or("").to_string(),
            format!("{:?}", edge.confidence).to_ascii_lowercase(),
        ));
    }
    out.sort();
    out.dedup();
    out
}

fn row(
    file: &str,
    role: &'static str,
    topic: &str,
    confidence: &str,
) -> (String, &'static str, String, String) {
    (file.into(), role, topic.into(), confidence.into())
}

const POM: &str = "<project><dependencies><dependency><groupId>org.springframework.cloud</groupId>\
<artifactId>spring-cloud-stream-binder-kafka</artifactId></dependency></dependencies></project>\n";
const PLAIN_POM: &str = "<project><dependencies/></project>\n";

const UPPER: &str = "package a;\nimport java.util.function.Function;\nimport org.springframework.context.annotation.Bean;\npublic class App {\n  @Bean\n  public Function<String, String> upper() { return s -> s; }\n}\n";

fn destinations(input: &str, output: &str) -> String {
    format!(
        "spring:\n  cloud:\n    stream:\n      bindings:\n        upper-in-0:\n          destination: {input}\n        upper-out-0:\n          destination: {output}\n"
    )
}

const RES: &str = "src/main/resources/application.yml";

#[test]
fn two_modules_never_share_bindings_and_a_plain_module_emits_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    for (module, pom) in [("a", POM), ("b", POM), ("plain", PLAIN_POM)] {
        write(&root, &format!("{module}/pom.xml"), pom);
        write(&root, &format!("{module}/src/main/java/App.java"), UPPER);
    }
    write(
        &root,
        &format!("a/{RES}"),
        &destinations("a.words", "a.loud"),
    );
    write(
        &root,
        &format!("b/{RES}"),
        &destinations("b.words", "b.loud"),
    );
    // Test configuration and a test-source bean change nothing.
    write(
        &root,
        "a/src/test/resources/application.yml",
        &destinations("test.in", "test.out"),
    );
    write(
        &root,
        "a/src/test/java/Stub.java",
        &UPPER.replace("upper", "stub"),
    );
    // A look-alike `Consumer` that is not java.util.function.
    write(
        &root,
        "a/src/main/java/Other.java",
        "import com.acme.Consumer;\nimport java.util.function.Supplier;\nimport org.springframework.context.annotation.Bean;\nclass Other {\n  @Bean\n  Consumer<String> custom() { return null; }\n}\n",
    );
    let state = state_for(&root);
    assert_eq!(
        rows(&state),
        [
            row("a/App.java", "pub", "a.loud", "exact"),
            row("a/App.java", "sub", "a.words", "exact"),
            row("b/App.java", "pub", "b.loud", "exact"),
            row("b/App.java", "sub", "b.words", "exact"),
        ]
    );
}

#[test]
fn a_reload_follows_the_configuration_the_build_file_and_a_sibling_bean() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "a/pom.xml", POM);
    write(&root, "a/src/main/java/App.java", UPPER);
    write(
        &root,
        &format!("a/{RES}"),
        &destinations("first.in", "first.out"),
    );
    let state = state_for(&root);
    // Seeds the differential VFS.
    WorkspaceIndexer::reload(&state);

    write(
        &root,
        &format!("a/{RES}"),
        &destinations("second.in", "first.out"),
    );
    WorkspaceIndexer::reload_paths(&state, &[root.join("a").join(RES)]);
    assert_eq!(
        rows(&state),
        [
            row("a/App.java", "pub", "first.out", "exact"),
            row("a/App.java", "sub", "second.in", "exact"),
        ]
    );

    // A sibling bean ends the single-bean binding of an unconfigured module.
    std::fs::remove_file(root.join("a").join(RES)).unwrap();
    WorkspaceIndexer::reload_paths(&state, &[root.join("a").join(RES)]);
    assert_eq!(
        rows(&state),
        [
            row("a/App.java", "pub", "upper-out-0", "heuristic"),
            row("a/App.java", "sub", "upper-in-0", "heuristic"),
        ]
    );
    write(
        &root,
        "a/src/main/java/Second.java",
        &UPPER.replace("upper", "second").replace("App", "Second"),
    );
    WorkspaceIndexer::reload_paths(&state, &[root.join("a/src/main/java/Second.java")]);
    assert_eq!(rows(&state), []);
    assert_eq!(state.snapshot().health.scs.beans_unbound, 2);
    std::fs::remove_file(root.join("a/src/main/java/Second.java")).unwrap();
    WorkspaceIndexer::reload_paths(&state, &[root.join("a/src/main/java/Second.java")]);
    assert_eq!(rows(&state).len(), 2);

    // The dependency goes: the unchanged source emits nothing any more.
    write(&root, "a/pom.xml", PLAIN_POM);
    WorkspaceIndexer::reload_paths(&state, &[root.join("a/pom.xml")]);
    assert_eq!(rows(&state), []);
}

#[test]
fn stream_bridge_stream_listener_and_kotlin_beans() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "j/pom.xml", POM);
    write(
        &root,
        "j/src/main/java/Send.java",
        "import org.springframework.cloud.stream.function.StreamBridge;\nimport org.springframework.cloud.stream.annotation.StreamListener;\nimport org.springframework.cloud.stream.messaging.Processor;\nimport org.springframework.messaging.handler.annotation.SendTo;\nclass Send {\n  private static final String OUT = \"orders-out-0\";\n  void go(Object o, String dynamic) {\n    bridge.send(OUT, o);\n    bridge.send(\"audit\", o);\n    bridge.send(dynamic, o);\n    mailer.send(\"not-a-binding\", o);\n  }\n  @StreamListener(Processor.INPUT)\n  @SendTo(Processor.OUTPUT)\n  String handle(String s) { return s; }\n  @SendTo(\"websocket-topic\")\n  String other(String s) { return s; }\n  private StreamBridge bridge;\n  private Mailer mailer;\n}\n",
    );
    write(
        &root,
        "j/src/main/resources/application.properties",
        "spring.cloud.stream.bindings.orders-out-0.destination=orders\n",
    );
    write(
        &root,
        "k/build.gradle.kts",
        "dependencies {\n    implementation(\"org.springframework.cloud:spring-cloud-stream-binder-rabbit\")\n}\n",
    );
    write(
        &root,
        "k/src/main/kotlin/App.kt",
        "import org.springframework.context.annotation.Bean\n\nclass App {\n    @Bean\n    fun uppercase(): (String) -> String = { it.uppercase() }\n}\n",
    );
    let state = state_for(&root);
    assert_eq!(
        rows(&state),
        [
            row("j/Send.java", "pub", "audit", "heuristic"),
            row("j/Send.java", "pub", "orders", "exact"),
            row("j/Send.java", "pub", "output", "heuristic"),
            row("j/Send.java", "sub", "input", "heuristic"),
            row("k/App.kt", "pub", "uppercase-out-0", "heuristic"),
            row("k/App.kt", "sub", "uppercase-in-0", "heuristic"),
        ]
    );
    // `bridge.send(dynamic, ..)` is counted, never guessed.
    assert_eq!(state.snapshot().health.scs.names_unresolved, 1);
}

/// The legacy `@EnableBinding(Source::class)` producer: `source.output().send(..)`.
#[test]
fn a_legacy_source_output_send_is_a_producer_on_the_output_binding() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "c/pom.xml", POM);
    write(
        &root,
        "c/src/main/resources/application.yml",
        "spring:\n  cloud:\n    stream:\n      bindings:\n        output:\n          destination: customer\n",
    );
    let kt = "package kafka.e2e.customer\n\nimport org.springframework.cloud.stream.messaging.Source\nimport org.springframework.stereotype.Service\n\n@Service\nclass Impl(private val producer: Source) {\n    fun save(c: Any) {\n        producer.output().send(c)\n    }\n}\n";
    write(&root, "c/src/main/kotlin/kafka/e2e/customer/Impl.kt", kt);
    write(
        &root,
        "c/src/main/java/Gate.java",
        "import org.springframework.cloud.stream.messaging.Processor;\nclass Gate {\n  private final Processor proc;\n  void go(Object m) {\n    this.proc\n      .output().send(m);\n  }\n}\n",
    );
    // Decoys: another `Source`, a receiver that is no binding interface, a file that is no
    // Spring Cloud Stream, a receiver declared two ways.
    write(
        &root,
        "c/src/main/kotlin/Local.kt",
        "import org.springframework.cloud.stream.messaging.Sink\n\nclass Source { fun output() = this }\nclass Local(private val source: Source, private val mail: Mailer, private val s: Sink) {\n    fun go(c: Any) {\n        source.output().send(c)\n        mail.output().send(c)\n        s.output().send(c)\n    }\n}\n",
    );
    write(
        &root,
        "c/src/main/kotlin/Twice.kt",
        "import org.springframework.cloud.stream.messaging.Source\n\nclass Twice(private val source: Source) {\n    fun go(source: Mailer, c: Any) {\n        source.output().send(c)\n    }\n}\n",
    );
    write(
        &root,
        "c/src/main/kotlin/Other.kt",
        "import javax.xml.transform.Source\n\nclass Other(private val source: Source) {\n    fun go(c: Any) {\n        source.output().send(c)\n    }\n}\n",
    );
    let state = state_for(&root);
    assert_eq!(
        rows(&state),
        [
            row("c/Gate.java", "pub", "customer", "exact"),
            row("c/Impl.kt", "pub", "customer", "exact"),
        ]
    );
}

/// Commandment 5: nothing else a Spring file holds, and no unprintable destination, reaches
/// the graph, a tool answer, the health summary or the parse cache files.
#[tokio::test]
async fn no_configuration_secret_reaches_the_graph_a_tool_or_the_cache() {
    // Built at runtime: never a key-shaped literal in the source.
    let canary = |tag: &str| ["Zq", "canary", tag].concat();
    let password = [canary("pass").as_str(), "-hunter2"].concat();
    let weak = ["hunter2", "-prod-", &canary("weak")].concat();
    let url = ["amqp://admin:", &canary("url"), "@broker.internal/v"].concat();
    let jaas = ["org.Login required password=\"", &canary("jaas"), "\";"].concat();
    let key = [
        ["sk", "_live_"].concat(),
        canary("key"),
        "0123456789".into(),
    ]
    .concat();

    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "a/pom.xml", POM);
    write(&root, "a/src/main/java/App.java", UPPER);
    write(
        &root,
        &format!("a/{RES}"),
        &format!(
            "spring:\n  rabbitmq:\n    password: {password}\n    addresses: {url}\n  cloud:\n    stream:\n      kafka:\n        binder:\n          brokers: {url}\n          jaas:\n            options:\n              password: {password}\n          configuration:\n            sasl.jaas.config: '{jaas}'\n      binders:\n        one:\n          type: {weak}\n          environment:\n            password: {password}\n      default-binder: {key}\n      function:\n        bindings:\n          upper-out-0: {weak}\n      bindings:\n        upper-in-0:\n          destination: {url}\n          group: {key}\n        upper-out-0:\n          destination: {weak}\n        extra-in-0:\n          destination: ${{TOPIC:{weak}}}\n"
        ),
    );
    // A refused `StreamBridge.send` name is not among the binding facts the cache stores.
    let sender = mesh_parsers::PolyglotIndexer::extract(
        Path::new("src/main/java/Send.java"),
        &format!(
            "import org.springframework.cloud.stream.function.StreamBridge;\nclass Send {{\n  StreamBridge bridge;\n  void go(Object o) {{\n    bridge.send(\"{weak}\", o);\n    bridge.send(\"{key}\", o);\n    bridge.send(\"audit\", o);\n  }}\n}}\n"
        ),
        0,
    );
    let facts = serde_json::to_string(&sender.scs).unwrap();
    assert!(
        facts.contains("audit") && !facts.contains("canary"),
        "{facts}"
    );
    assert_eq!(sender.scs.unresolved, 2);
    let cache_dir = tempfile::tempdir().unwrap();
    let db = cache_dir.path().join("cache.db");
    let cache = PersistentIndexCache::open(db.clone(), u64::MAX).expect("cache");
    let state = state_for(&root);
    let snap = WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        None,
        Some(&cache),
    );
    state.install_snapshot(snap);

    let snap = state.snapshot();
    let mut seen = format!(
        "{:?}\n{:?}\n{}\n",
        snap.contract_graph.all_nodes().collect::<Vec<_>>(),
        snap.contract_graph.all_edges(),
        snap.health.render_summary(10),
    );
    drop(snap);
    for (tool, args) in [
        ("visualize_mesh", json!({})),
        ("event_anomalies", json!({})),
        (
            "analyze_impact",
            json!({"target": "upper-out-0", "depth": 3}),
        ),
        ("trace_flow", json!({"entry": "upper-out-0"})),
    ] {
        match ToolRegistry::call_tool(tool, args, state.clone()).await {
            Ok(v) => seen += v["content"][0]["text"].as_str().unwrap_or(""),
            Err(e) => seen += &format!("{e:?}"),
        }
    }
    // The unreadable destination is a visible unresolved topic, not the binding name.
    assert!(seen.contains("${scs.unreadable.upper-in-0}"), "{seen}");
    drop(cache);
    let mut stored = Vec::new();
    for entry in std::fs::read_dir(cache_dir.path()).unwrap() {
        stored.extend(std::fs::read(entry.unwrap().path()).unwrap());
    }
    assert!(!stored.is_empty());
    let seen = seen.to_ascii_lowercase();
    let stored = String::from_utf8_lossy(&stored).to_ascii_lowercase();
    for tag in ["pass", "weak", "url", "jaas", "key"] {
        let needle = canary(tag).to_ascii_lowercase();
        if let Some(at) = seen.find(&needle) {
            panic!(
                "{tag} reached an answer: {}",
                String::from_utf8_lossy(
                    &seen.as_bytes()[at.saturating_sub(200)..(at + 60).min(seen.len())]
                )
            );
        }
        assert!(!stored.contains(&needle), "{tag} reached the cache");
    }
    assert!(!seen.contains("broker.internal") && !stored.contains("broker.internal"));
}

#[test]
fn the_per_file_cap_is_counted() {
    let sends: String = (0..257)
        .map(|i| format!("    bridge.send(\"b{i}-out-0\", o);\n"))
        .collect();
    let source = format!(
        "import org.springframework.cloud.stream.function.StreamBridge;\nclass Send {{\n  StreamBridge bridge;\n  void go(Object o) {{\n{sends}  }}\n}}\n"
    );
    let index =
        mesh_parsers::PolyglotIndexer::extract(Path::new("src/main/java/Send.java"), &source, 0);
    assert_eq!(index.scs.sites.len(), 256);
    assert_eq!(index.scs.dropped, 1);
}

#[test]
fn a_bean_name_is_resolved_or_counted_never_the_method_name() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "a/pom.xml", POM);
    write(
        &root,
        "a/src/main/java/App.java",
        &UPPER.replace(
            "@Bean\n",
            "static final String NAME = \"realname\";\n  @Bean(name = NAME)\n",
        ),
    );
    write(
        &root,
        &format!("a/{RES}"),
        "spring.cloud.stream:\n  bindings:\n    realname-in-0.destination: real-topic\n    upper-in-0.destination: wrong-topic\n",
    );
    let state = state_for(&root);
    assert_eq!(
        rows(&state),
        [
            row("a/App.java", "pub", "realname-out-0", "heuristic"),
            row("a/App.java", "sub", "real-topic", "exact"),
        ]
    );

    // Another file's constant, and a function type curried twelve levels deep.
    let other = UPPER.replace("@Bean\n", "@Bean(name = Names.UPPER)\n");
    write(&root, "a/src/main/java/App.java", &other);
    let deep = format!("{}String{}", "Function<String, ".repeat(12), ">".repeat(12));
    write(
        &root,
        "a/src/main/java/Deep.java",
        &UPPER
            .replace("Function<String, String>", &deep)
            .replace("App", "Deep"),
    );
    let state = state_for(&root);
    assert_eq!(rows(&state), []);
    assert_eq!(state.snapshot().health.scs.beans_unread, 2);
}

#[tokio::test]
async fn an_oversized_configuration_is_unknown_not_absent() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "a/pom.xml", POM);
    write(&root, "a/src/main/java/App.java", UPPER);
    let small = destinations("real.in", "real.out");
    write(&root, &format!("a/{RES}"), &small);
    let state = state_for(&root);
    WorkspaceIndexer::reload(&state);
    let read = [
        row("a/App.java", "pub", "real.out", "exact"),
        row("a/App.java", "sub", "real.in", "exact"),
    ];
    assert_eq!(rows(&state), read);

    let big = format!("{small}{}", "# padding padding padding\n".repeat(16_000));
    write(&root, &format!("a/{RES}"), &big);
    let unread = [
        row(
            "a/App.java",
            "pub",
            "${scs.unreadable.upper-out-0}",
            "heuristic",
        ),
        row(
            "a/App.java",
            "sub",
            "${scs.unreadable.upper-in-0}",
            "heuristic",
        ),
    ];
    for cold in [false, true] {
        let state = if cold {
            state_for(&root)
        } else {
            WorkspaceIndexer::reload_paths(&state, &[root.join("a").join(RES)]);
            state.clone()
        };
        assert_eq!(rows(&state), unread, "cold={cold}");
        assert_eq!(state.snapshot().health.scs.configs_unread, 1);
        let answer = ToolRegistry::call_tool("event_anomalies", json!({}), state)
            .await
            .unwrap();
        let text = answer["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("1 configuration file(s) not read"), "{text}");
    }

    // The very same small bytes come back: they count as a change again.
    write(&root, &format!("a/{RES}"), &small);
    WorkspaceIndexer::reload_paths(&state, &[root.join("a").join(RES)]);
    assert_eq!(rows(&state), read);
    assert_eq!(state.snapshot().health.scs.configs_unread, 0);
}
