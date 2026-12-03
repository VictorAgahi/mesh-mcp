//! Java Kafka producers are read by the TYPE of the receiver, not by its name (9.0 T21), through
//! the real dispatch (`PolyglotIndexer`). Fixtures are hand-written; every negative decoy would
//! register its topic if the receiver were read by name alone.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{Broker, ContractGraph};
use mesh_parsers::languages::PolyglotIndexer;
use mesh_parsers::FileIndex;
use std::path::Path;

fn extract(code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new("src/main/java/p/C.java"), code, 0);
    assert!(!fi.parse_failed, "must parse");
    fi
}

/// `(topic, broker slug)` of every producer, sorted.
fn producers(fi: &FileIndex) -> Vec<(String, String)> {
    let mut out: Vec<_> = fi
        .producers
        .iter()
        .enumerate()
        .map(|(i, (_, t))| {
            let broker = fi
                .producer_brokers
                .iter()
                .find(|(j, _)| *j == i)
                .map_or("?", |(_, b)| b.slug());
            (t.to_string(), broker.to_string())
        })
        .collect();
    out.sort();
    out
}

fn topics(code: &str) -> Vec<String> {
    let fi = extract(code);
    producers(&fi).into_iter().map(|(t, _)| t).collect()
}

const KAFKA_IMPORTS: &str = "import org.springframework.kafka.core.KafkaTemplate;\nimport org.apache.kafka.clients.producer.KafkaProducer;\nimport org.apache.kafka.clients.producer.ProducerRecord;\n";

/// A class `C` importing the Kafka clients, with `members` as its body.
fn class(members: &str) -> String {
    format!("package p;\n{KAFKA_IMPORTS}public class C {{\n{members}\n}}\n")
}

#[test]
fn a_field_named_template_and_typed_kafka_template_is_a_producer() {
    let code = class(
        "  private KafkaTemplate<Long, Order> template;\n  void go(Order o) { template.send(\"orders\", o.getId(), o); }",
    );
    let fi = extract(&code);
    assert_eq!(
        producers(&fi),
        vec![("orders".to_string(), "kafka".to_string())]
    );
}

#[test]
fn a_constructor_parameter_is_a_producer_and_a_startup_send_belongs_to_the_class() {
    let code =
        class("  C(KafkaTemplate<String, String> out) { out.send(\"boot.topic\", \"up\"); }");
    assert_eq!(topics(&code), vec!["boot.topic"]);
}

#[test]
fn a_method_parameter_is_a_producer_under_any_name() {
    let code = class(
        "  void go(KafkaProducer<String, String> pub) { pub.send(new ProducerRecord<>(\"param.topic\", \"k\", \"v\")); }",
    );
    assert_eq!(topics(&code), vec!["param.topic"]);
}

#[test]
fn a_local_variable_is_a_producer_with_an_explicit_type_or_an_explicit_new() {
    let code = class(
        "  void a(Object ctx) { KafkaTemplate<String, String> t = lookup(ctx); t.send(\"local.a\", \"x\"); }\n\
         \x20 void b() { var p = new KafkaProducer<String, String>(props()); p.send(new ProducerRecord<String, String>(\"local.b\", \"v\")); }",
    );
    assert_eq!(topics(&code), vec!["local.a", "local.b"]);
}

#[test]
fn an_injected_member_is_a_producer_lombok_autowired_or_resource() {
    let lombok = "package p;\nimport org.springframework.kafka.core.KafkaOperations;\nimport lombok.RequiredArgsConstructor;\n@RequiredArgsConstructor\npublic class C {\n  private final KafkaOperations<String, String> events;\n  void go() { events.send(\"lombok.topic\", \"x\"); }\n}\n";
    assert_eq!(topics(lombok), vec!["lombok.topic"]);
    let wired = "package p;\nimport org.springframework.kafka.core.KafkaTemplate;\nimport org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;\npublic class C {\n  @Autowired private KafkaTemplate<String, String> wired;\n  @Resource private ReactiveKafkaProducerTemplate<String, String> reactive;\n  void a() { wired.send(\"autowired.topic\", \"x\"); }\n  void b() { this.reactive.send(\"resource.topic\", \"y\"); }\n}\n";
    assert_eq!(topics(wired), vec!["autowired.topic", "resource.topic"]);
}

#[test]
fn a_fully_qualified_type_needs_no_import() {
    let code = "package p;\npublic class C {\n  org.springframework.kafka.core.KafkaTemplate<String, String> sender;\n  void go() { sender.send(\"qualified.topic\", \"x\"); }\n}\n";
    assert_eq!(topics(code), vec!["qualified.topic"]);
}

#[test]
fn a_producer_record_with_a_literal_topic_is_read_and_a_dynamic_one_is_not() {
    let code = class(
        "  KafkaProducer<String, String> pub;\n\
         \x20 void a() { pub.send(new ProducerRecord<>(\"rec.literal\", \"v\")); }\n\
         \x20 void b(String t) { pub.send(new ProducerRecord<>(t, \"v\")); }\n\
         \x20 void c() { pub.send(new ProducerRecord<>(topicOf(), \"v\")); }",
    );
    assert_eq!(topics(&code), vec!["rec.literal"]);
}

#[test]
fn the_name_rule_still_reads_a_receiver_the_file_does_not_declare() {
    // Inherited from a superclass or injected by a framework the file does not show.
    let code = "package p;\npublic class C extends Base {\n  void a() { kafkaTemplate.send(\"legacy.a\", \"x\"); }\n  void b() { this.kafkaTemplate.send(\"legacy.b\", \"x\"); }\n  void c() { other.send(\"not.a.topic\", \"x\"); }\n}\n";
    assert_eq!(topics(code), vec!["legacy.a", "legacy.b"]);
}

// ---- decoys -----------------------------------------------------------------------------

#[test]
fn a_kafka_named_variable_of_another_type_is_not_a_producer() {
    let code = "package p;\nimport org.springframework.amqp.rabbit.core.RabbitTemplate;\nimport org.springframework.kafka.core.KafkaTemplate;\npublic class C {\n  private RabbitTemplate kafkaTemplate;\n  void go() { kafkaTemplate.send(\"rabbit.not.kafka\", \"x\"); }\n}\n";
    // It is a RabbitMQ producer (T8a), and nothing else.
    assert_eq!(
        producers(&extract(code)),
        vec![("rabbit.not.kafka".to_string(), "rabbitmq".to_string())]
    );
}

#[test]
fn a_send_on_an_unrelated_type_or_an_unknown_name_is_not_a_producer() {
    let code = class(
        "  private RestTemplate template;\n  private Mailer mailer;\n  void go() { template.send(\"rest.topic\", \"x\"); mailer.send(\"mail.topic\", \"x\"); undeclared.send(\"nobody.topic\", \"x\"); }",
    );
    assert!(topics(&code).is_empty());
}

#[test]
fn a_parameter_of_another_type_hides_the_kafka_field_and_the_reverse() {
    let code = class(
        "  private KafkaTemplate<String, String> template;\n\
         \x20 void hidden(Mailer template) { template.send(\"shadow.topic\", \"x\"); }\n\
         \x20 void kept() { template.send(\"field.topic\", \"x\"); }\n\
         \x20 void viaThis(Mailer template) { this.template.send(\"this.topic\", \"x\"); }",
    );
    // `hidden` reads nothing; `kept` and `viaThis` (the field, through `this`) are producers.
    let fi = extract(&code);
    let mut got = producers(&fi);
    got.sort();
    assert_eq!(
        got,
        vec![
            ("field.topic".to_string(), "kafka".to_string()),
            ("this.topic".to_string(), "kafka".to_string()),
        ]
    );
}

#[test]
fn a_kafka_parameter_hides_a_field_of_another_type() {
    let code = class(
        "  private Mailer out;\n  void go(KafkaTemplate<String, String> out) { out.send(\"param.wins\", \"x\"); }",
    );
    assert_eq!(topics(&code), vec!["param.wins"]);
}

#[test]
fn a_same_named_class_of_another_library_is_not_the_kafka_client() {
    let imported = "package p;\nimport com.acme.legacy.KafkaTemplate;\npublic class C {\n  KafkaTemplate<String, String> template;\n  void go() { template.send(\"acme.topic\", \"x\"); }\n}\n";
    assert!(topics(imported).is_empty());
    let own = "package p;\nimport org.springframework.kafka.core.KafkaTemplate;\npublic class C {\n  static class KafkaTemplate<K, V> { void send(String a, V b) {} }\n  KafkaTemplate<String, String> template;\n  void go() { template.send(\"own.topic\", \"x\"); }\n}\n";
    assert!(topics(own).is_empty());
}

#[test]
fn a_commented_out_call_and_a_string_are_not_call_sites() {
    let code = class(
        "  private KafkaTemplate<String, String> kafkaTemplate;\n\
         \x20 void go() {\n\
         \x20   // kafkaTemplate.send(\"line.comment\", \"x\");\n\
         \x20   /* kafkaTemplate.send(\"block.comment\", \"x\"); */\n\
         \x20   String s = \"kafkaTemplate.send(\\\"in.string\\\", x)\";\n\
         \x20 }",
    );
    assert!(topics(&code).is_empty());
}

#[test]
fn a_dynamic_topic_is_unresolved_never_guessed() {
    let code = class(
        "  private KafkaTemplate<String, String> template;\n  private static final String CONST = \"const.topic\";\n\
         \x20 void a(String t) { template.send(t, \"x\"); }\n\
         \x20 void b(String s) { template.send(\"prefix.\" + s, \"x\"); }\n\
         \x20 void c() { template.send(topicOf(), \"x\"); }\n\
         \x20 void d() { logger.info(\"later.string\"); }",
    );
    assert!(topics(&code).is_empty());
}

/// Ticket 72: a `static final` string of the class is a topic the call writes (it was read as
/// nothing before); one reassigned or declared twice still is not.
#[test]
fn a_string_constant_of_the_class_is_the_topic() {
    let code = class(
        "  private KafkaTemplate<String, String> template;\n  private static final String CONST = \"const.topic\";\n\
         \x20 void d() { template.send(CONST, \"x\"); logger.info(\"later.string\"); }",
    );
    assert_eq!(topics(&code), vec!["const.topic"]);
    let twice = class(
        "  private KafkaTemplate<String, String> template;\n  String t = \"a.topic\";\n  String t = \"b.topic\";\n\
         \x20 void d() { template.send(t, \"x\"); }",
    );
    assert!(topics(&twice).is_empty());
}

// ---- placeholders ------------------------------------------------------------------------

#[test]
fn a_value_placeholder_is_read_and_a_local_hides_the_field() {
    let code = class(
        "  @Value(\"${app.topic}\") private String topic;\n  private KafkaTemplate<String, String> template;\n\
         \x20 void a() { template.send(topic, \"x\"); }\n\
         \x20 void b(String topic) { template.send(topic, \"x\"); }\n\
         \x20 void c(String topic) { template.send(this.topic, \"x\"); }",
    );
    assert_eq!(topics(&code), vec!["${app.topic}", "${app.topic}"]);
}

/// A default that is a credential never reaches the file index, the graph or a tool answer
/// (the canaries are built at runtime: no key-shaped literal in the source).
#[test]
fn a_credential_shaped_placeholder_default_does_not_leak() {
    let token = ["sk", "live", "abcdef0123456789xyz"].join("_");
    let url = format!("postgres://u:{}@h/x", "pw0rd");
    let code = format!(
        "package p;\n{KAFKA_IMPORTS}public class C {{\n  @Value(\"${{app.a:{token}}}\") private String a;\n  @Value(\"${{app.b:{url}}}\") private String b;\n  private KafkaTemplate<String, String> template;\n  void x() {{ template.send(a, \"x\"); }}\n  void y() {{ template.send(b, \"x\"); }}\n}}\n"
    );
    let fi = extract(&code);
    let mut graph = ContractGraph::new();
    fi.clone().apply(&mut graph);
    let dump = format!(
        "{fi:?}{:?}{:?}",
        graph.all_edges(),
        graph.all_nodes().collect::<Vec<_>>()
    );
    for canary in [token.as_str(), "pw0rd", "u:pw0rd"] {
        assert!(
            !dump
                .to_ascii_lowercase()
                .contains(&canary.to_ascii_lowercase()),
            "{canary} reached the index or the graph"
        );
    }
    assert_eq!(
        topics(&code),
        vec!["${app.a}", "${app.b}"],
        "placeholders stay visible, defaults are gone"
    );
}

#[test]
fn typed_producers_are_recorded_under_kafka_and_other_brokers_keep_theirs() {
    let code = "package p;\nimport org.springframework.kafka.core.KafkaTemplate;\nimport org.springframework.amqp.rabbit.core.RabbitTemplate;\npublic class C {\n  KafkaTemplate<String, String> template;\n  RabbitTemplate rabbit;\n  void go() { template.send(\"k.out\", \"x\"); rabbit.convertAndSend(\"r.out\", \"x\"); }\n}\n";
    let fi = extract(code);
    assert_eq!(
        producers(&fi),
        vec![
            ("k.out".to_string(), Broker::Kafka.slug().to_string()),
            ("r.out".to_string(), Broker::RabbitMq.slug().to_string()),
        ]
    );
}
