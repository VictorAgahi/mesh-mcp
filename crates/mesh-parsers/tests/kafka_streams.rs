//! Kafka Streams sources and sinks (9.0 T30). Fixtures are hand-written.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::Broker;
use mesh_parsers::languages::PolyglotIndexer;
use mesh_parsers::FileIndex;
use std::path::Path;

fn index(file: &str, code: &str) -> FileIndex {
    let out = PolyglotIndexer::extract(Path::new(file), code, 0);
    assert!(!out.parse_failed, "must parse");
    out
}

/// `(role, topic, first line)` of every producer and consumer, all under `kafka`.
fn sites(out: &FileIndex) -> Vec<(char, String, usize)> {
    let mut found = Vec::new();
    for (role, list, brokers) in [
        ('c', &out.consumers, &out.consumer_brokers),
        ('p', &out.producers, &out.producer_brokers),
    ] {
        for (i, (node, topic)) in list.iter().enumerate() {
            assert!(brokers.contains(&(i, Broker::Kafka)), "{topic}");
            found.push((role, topic.to_string(), out.nodes[*node].line_start));
        }
    }
    found.sort_by_key(|(role, topic, line)| (*line, *role, topic.clone()));
    found
}

fn row(role: char, topic: &str, line: usize) -> (char, String, usize) {
    (role, topic.to_string(), line)
}

#[test]
fn java_sources_and_sinks() {
    let code = r#"package x;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;

class Topology {
    void build(StreamsBuilder builder) {
        KStream<Long, String> in = builder
                .stream("payment-orders", Consumed.with(a, b));
        in.join(
                builder.stream(Topics.STOCK),
                (l, r) -> r)
            .to("orders");
        builder.<Long, String>table(CATEGORIES);
        builder.globalTable(this.reference);
        builder.stream(List.of("a", CATEGORIES));
        var counts = in.groupByKey().count();
        counts.toStream().to("counted", Produced.with(a, b));
        in.through("via").repartition(Repartitioned.as("internal")).to(injected);
    }
    private static final String CATEGORIES = "categories";
    private final String reference = "reference";
    @Value("${out.topic}")
    private String injected;
}
class Topics { static final String STOCK = "stock-orders"; }
"#;
    assert_eq!(
        sites(&index("Topology.java", code)),
        vec![
            row('c', "payment-orders", 8),
            row('c', "stock-orders", 10),
            row('p', "orders", 12),
            row('c', "categories", 13),
            row('c', "reference", 14),
            row('c', "a", 15),
            row('c', "categories", 15),
            row('p', "counted", 17),
            row('c', "via", 18),
            row('p', "${out.topic}", 18),
            row('p', "via", 18),
        ]
    );
}

#[test]
fn java_decoys_in_a_streams_file_register_nothing() {
    let code = r#"package x;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import java.util.*;

class Decoys {
    private String mutable = "mutable";
    private final List<String> many = List.of("m");
    @Value("${many.topics}")
    private List<String> injectedMany;

    void run(StreamsBuilder builder, DSLContext jooq, Flux<String> flux, List<String> names,
             String parameter, CompletableFuture<String> future, KStream<String, String> real) {
        names.stream().map(n -> n).to("reactor-like");
        jooq.table("orders_table");
        flux.to("flux-to");
        assertThat(parameter).to("assertion");
        builder.build().describe().to("not-a-stream");
        real.count().to("unknown-method");
        real.groupByKey().to("grouped-has-no-to");
        real.foreach((k, v) -> v.stream("lambda"));
        names.forEach(builder -> builder.stream("shadowed"));
        builder.stream(parameter);
        builder.stream(mutable);
        builder.stream(many);
        builder.stream(injectedMany);
        builder.stream(future);
        builder.stream(unknown);
        builder.stream(Pattern.compile("orders-.*"));
        builder.stream("has space");
        builder.table("x" + parameter);
        real.to((k, v, ctx) -> "dynamic");
        real.repartition(Repartitioned.as("internal"));
        KStream<String, String>[] branches = real.branch(p);
        List<KStream<String, String>> list = null;
        list.to("a-list");
    }
}
"#;
    assert_eq!(sites(&index("Decoys.java", code)), vec![]);
}

#[test]
fn the_gate_needs_the_import_and_the_library_type() {
    // A project class of the same name, in a file that imports another part of Streams.
    let hidden = r#"package x;
import org.apache.kafka.streams.KeyValue;
class A { void f(StreamsBuilder builder, KStream s) { builder.stream("a"); s.to("b"); } }
"#;
    assert_eq!(sites(&index("A.java", hidden)), vec![]);
    let own = r#"package x;
import org.apache.kafka.streams.*;
import com.acme.StreamsBuilder;
class A { void f(StreamsBuilder builder) { builder.stream("a"); } }
"#;
    assert_eq!(sites(&index("A.java", own)), vec![]);
    let local = r#"package x;
import org.apache.kafka.streams.*;
class StreamsBuilder {}
class A { void f(StreamsBuilder builder) { builder.stream("a"); } }
"#;
    assert_eq!(sites(&index("A.java", local)), vec![]);
    // The name only in a comment is no import.
    let comment = r#"package x;
// org.apache.kafka.streams
class A { void f(StreamsBuilder builder) { builder.stream("a"); } }
"#;
    assert_eq!(sites(&index("A.java", comment)), vec![]);
    let qualified = r#"package x;
import org.apache.kafka.streams.KeyValue;
class A {
    void f(org.apache.kafka.streams.StreamsBuilder b) { b.stream("full"); }
    void g() { new org.apache.kafka.streams.StreamsBuilder().table("new"); }
}
"#;
    assert_eq!(
        sites(&index("A.java", qualified)),
        vec![row('c', "full", 4), row('c', "new", 5)]
    );
}

#[test]
fn a_credential_constant_names_nothing() {
    let secret = ["hunter2", "-prod"].concat();
    let code = format!(
        r#"import org.apache.kafka.streams.StreamsBuilder;
class A {{
    static final String DB_PASSWORD = "{secret}";
    static final String OTHER = "orders";
    void f(StreamsBuilder b) {{ b.stream(DB_PASSWORD); b.stream(OTHER); }}
}}
"#
    );
    assert_eq!(sites(&index("A.java", &code)), vec![row('c', "orders", 5)]);
}

#[test]
fn kotlin_sources_sinks_and_decoys() {
    let code = r#"package x

import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Produced

const val INPUT = "orders-in"

object Topics {
    const val AUDIT = "audit"
}

class Pipeline(private val audit: KStream<String, String>) {
    fun build(builder: StreamsBuilder, names: List<String>, parameter: String) {
        val orders = builder.stream<String, String>(INPUT)
        orders.filter { _, v -> v != null }
            .to(OUTPUT, Produced.with(a, b))
        builder.table<String, String>("customers").toStream().through("via")
        builder.stream<String, String>(listOf("a", "b"))
        audit.to(Topics.AUDIT)
        names.stream().to("not-kafka")
        db.table("jooq")
        builder.stream<String, String>(parameter)
        orders.to("tpl-$parameter")
        orders.to { key, value, context -> "dynamic" }
        orders.also { it.to("implicit-it") }
        val pair = orders to "infix"
    }

    private var mutable = "mutable"

    fun other() {
        val local = StreamsBuilder()
        local.globalTable<String, String>("reference")
        local.stream<String, String>(mutable)
    }

    companion object {
        const val OUTPUT = "orders-out"
    }
}
"#;
    assert_eq!(
        sites(&index("Pipeline.kt", code)),
        vec![
            row('c', "orders-in", 15),
            row('p', "orders-out", 17),
            row('c', "customers", 18),
            row('c', "via", 18),
            row('p', "via", 18),
            row('c', "a", 19),
            row('c', "b", 19),
            row('p', "audit", 20),
            row('c', "reference", 34),
        ]
    );
}

#[test]
fn the_site_cap_is_counted() {
    let calls = "b.stream(\"t\");\n".repeat(2_001);
    let code = format!(
        "import org.apache.kafka.streams.StreamsBuilder;\nclass A {{ void f(StreamsBuilder b) {{\n{calls}}} }}\n"
    );
    let out = index("A.java", &code);
    assert_eq!(out.consumers.len(), 2_000);
    assert!(out.jvm_brokers_capped);
}

#[test]
fn the_chain_and_declaration_caps_are_counted() {
    let java = |body: &str| {
        index(
            "A.java",
            &format!(
                "import org.apache.kafka.streams.StreamsBuilder;\nclass A {{ void f(StreamsBuilder b) {{\n{body}}} }}\n"
            ),
        )
    };
    let chain = |filters: usize| {
        let links = ".filter(p)\n".repeat(filters);
        java(&format!("b.stream(\"in\")\n{links}.to(\"out\");\n"))
    };
    let short = chain(100);
    assert_eq!(
        (short.producers.len(), short.jvm_brokers_capped),
        (1, false)
    );
    let long = chain(200);
    assert_eq!((long.producers.len(), long.jvm_brokers_capped), (0, true));
    let locals: String = (0..16_400).map(|i| format!("int v{i};\n")).collect();
    assert!(java(&locals).jvm_brokers_capped);
}

#[test]
fn a_connection_string_written_as_a_topic_registers_nothing() {
    // Built at runtime so that no credential-shaped literal sits in the repository.
    let url = format!("postgres://{}:{}@host/db", "reader", "pw");
    let code = format!(
        r#"package x;
import org.apache.kafka.streams.StreamsBuilder;
class T {{
    void build(StreamsBuilder builder) {{
        builder.stream("{url}").to("clean-topic");
    }}
}}
"#
    );
    assert_eq!(
        sites(&index("T.java", &code)),
        vec![row('p', "clean-topic", 5)]
    );
}

/// Constants are keyed by the owner's simple name: two types sharing it resolve nothing,
/// rather than whichever was declared last (9.0 T32).
#[test]
fn an_owner_name_declared_twice_resolves_no_constant() {
    let java = r#"package x;
import org.apache.kafka.streams.StreamsBuilder;
class Outer1 {
    static class Topics { static final String ORDERS = "a-orders"; }
    void f(StreamsBuilder b) { b.stream(Topics.ORDERS); b.stream(Single.NAME); }
}
class Outer2 {
    static class Topics { static final String OTHER = "b-other"; static final String ORDERS = "b-orders"; }
    void g(StreamsBuilder b) { b.stream(Topics.OTHER); }
}
class Single { static final String NAME = "kept"; }
"#;
    assert_eq!(sites(&index("A.java", java)), vec![row('c', "kept", 5)]);
    // Declared by one of the two only: the other `Topics` may be the one that is meant.
    let one_sided = r#"package x;
import org.apache.kafka.streams.StreamsBuilder;
class Outer1 { static class Topics { static final String ORDERS = "a-orders"; } }
class Outer2 {
    static class Topics {}
    void g(StreamsBuilder b) { b.stream(Topics.ORDERS); }
}
"#;
    assert_eq!(sites(&index("B.java", one_sided)), vec![]);
    let kotlin = r#"package x
import org.apache.kafka.streams.StreamsBuilder
class Outer1 {
    object Topics { const val ORDERS = "a-orders" }
    fun f(b: StreamsBuilder) { b.stream<String, String>(Topics.ORDERS) }
}
class Outer2 {
    object Topics { const val ORDERS = "b-orders" }
}
"#;
    assert_eq!(sites(&index("A.kt", kotlin)), vec![]);
}

/// A single-type import of the owner's name: outside the type that nests the local one, the name
/// means the imported class, whose constants this file does not hold (9.0 T32).
#[test]
fn an_imported_owner_name_resolves_no_local_constant() {
    let java = r#"package x;
import com.lib.Topics;
import org.apache.kafka.streams.StreamsBuilder;
class A { static class Topics { static final String ORDERS = "a-orders"; } }
class B { void f(StreamsBuilder b) { b.stream(Topics.ORDERS); } }
"#;
    assert_eq!(sites(&index("A.java", java)), vec![]);
}
