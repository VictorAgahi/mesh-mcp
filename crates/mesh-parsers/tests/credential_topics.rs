//! A credential-looking literal never becomes a topic name, whatever reads it (9.0 T31).
//! Every secret here is fake and assembled at run time.

#![allow(clippy::expect_used, clippy::type_complexity)]

use std::path::Path;

use mesh_parsers::{FileIndex, PolyglotIndexer};

const MARK: &str = "qzcanaryq";

fn dsn() -> String {
    ["post", "gres://svc:", MARK, "@db.internal/orders"].concat()
}

fn extract(path: &str, source: &str) -> FileIndex {
    PolyglotIndexer::extract(Path::new(path), &source.replace("DSN", &dsn()), 0)
}

fn topics(pairs: &[(usize, mesh_core::CompactStr)]) -> Vec<&str> {
    pairs.iter().map(|(_, t)| t.as_str()).collect()
}

/// What the graph and the parse cache hold, less the two fields that are source text.
fn without_source_text(mut index: FileIndex) -> String {
    for node in &mut index.nodes {
        node.signature = None;
        node.docstring = None;
    }
    serde_json::to_string(&index)
        .expect("serializable")
        .to_ascii_lowercase()
}

#[test]
fn every_reader_drops_the_literal_and_keeps_its_neighbour() {
    // (file, source, refused sites, producers kept, consumers kept)
    let cases: [(&str, &str, u32, &[&str], &[&str]); 7] = [
        (
            "svc/src/main/java/demo/A.java",
            "package demo;\nimport org.springframework.kafka.core.KafkaTemplate;\nimport org.springframework.kafka.annotation.KafkaListener;\nimport org.springframework.amqp.rabbit.annotation.RabbitListener;\nclass A {\n  KafkaTemplate<String,String> kafkaTemplate;\n  void a() {\n    kafkaTemplate.send(\"DSN\", \"x\");\n  }\n  void d() {\n    kafkaTemplate.send(\"orders.created\", \"x\");\n  }\n  @KafkaListener(topics = \"DSN\")\n  void b(String m) {}\n  @RabbitListener(queues = \"orders.paid\")\n  void c(String m) {}\n}\n",
            2,
            &["orders.created"],
            &["orders.paid"],
        ),
        (
            "svc/src/main/kotlin/demo/K.kt",
            "package demo\nimport org.springframework.kafka.core.KafkaTemplate\nclass K(val kafkaTemplate: KafkaTemplate<String, String>) {\n    fun a() {\n        kafkaTemplate.send(\"DSN\", \"x\")\n    }\n    fun d() {\n        kafkaTemplate.send(\"orders.created\", \"x\")\n    }\n}\n",
            1,
            &["orders.created"],
            &[],
        ),
        (
            "svc/src/a.ts",
            "import { Kafka } from 'kafkajs';\nconst producer = new Kafka({ brokers: ['b'] }).producer();\nexport async function a() {\n  await producer.send({ topic: 'DSN', messages: [] });\n  await producer.send({ topic: 'orders.created', messages: [] });\n}\n",
            1,
            &["orders.created"],
            &[],
        ),
        (
            "svc/app/a.py",
            "from kafka import KafkaProducer\nproducer = KafkaProducer()\ndef a():\n    producer.send(\"DSN\", b\"x\")\n    producer.send(\"orders.created\", b\"x\")\n",
            1,
            &["orders.created"],
            &[],
        ),
        (
            "svc/main.go",
            "package main\nimport \"github.com/segmentio/kafka-go\"\nfunc a() {\n\t_ = &kafka.Writer{Topic: \"DSN\"}\n\t_ = &kafka.Writer{Topic: \"orders.created\"}\n}\n",
            1,
            &["orders.created"],
            &[],
        ),
        (
            "svc/cs/A.cs",
            "using Confluent.Kafka;\nclass A {\n  async Task a(IProducer<string,string> producer) {\n    await producer.ProduceAsync(\"DSN\", new Message<string,string>());\n    await producer.ProduceAsync(\"orders.created\", new Message<string,string>());\n  }\n}\n",
            1,
            &["orders.created"],
            &[],
        ),
        (
            "svc/db/a.sql",
            "SELECT pg_notify('DSN', 'x');\nSELECT pg_notify('orders_created', 'x');\n",
            1,
            &["orders_created"],
            &[],
        ),
    ];
    for (path, source, refused, producers, consumers) in cases {
        let index = extract(path, source);
        assert_eq!(index.credential_topics_refused, refused, "{path}");
        assert_eq!(topics(&index.producers), producers, "{path}");
        assert_eq!(topics(&index.consumers), consumers, "{path}");
        // Brokers follow their pair when an earlier one is dropped.
        for (pair, _) in &index.producer_brokers {
            assert!(*pair < index.producers.len(), "{path}");
        }
        let stored = without_source_text(index);
        assert!(!stored.contains(MARK), "{path}: {stored}");
    }
}

#[test]
fn a_custom_pattern_capture_passes_the_same_gate() {
    let pattern = mesh_parsers::CompiledPattern::compile(&mesh_core::CustomPatternConfig {
        name: "legacy".into(),
        kind: mesh_core::PatternKind::TopicProducer,
        file_pattern: None,
        regex: r#"bus\.fire\("([^"]+)""#.into(),
        target_group: 1,
        topic: None,
        consumer_group: None,
        confidence: None,
    })
    .expect("valid regex");
    let source = format!("bus.fire(\"{}\");\nbus.fire(\"orders.created\");\n", dsn());
    let mut index =
        PolyglotIndexer::extract_custom_patterns(Path::new("svc/src/a.ts"), &source, 0, &[pattern]);
    index.apply_placeholder_policy(mesh_core::PlaceholderDefaults::Strip);
    assert_eq!(index.credential_topics_refused, 1);
    assert_eq!(topics(&index.producers), ["orders.created"]);
    assert!(!without_source_text(index).contains(MARK));
}

#[test]
fn brokers_and_member_sites_move_with_their_pair() {
    let mut index = FileIndex::default();
    for (owner, topic) in [dsn(), "orders".into(), dsn(), "JobQueue.EMAIL".into()]
        .into_iter()
        .enumerate()
    {
        index.producers.push((owner, topic.into()));
    }
    index.producer_brokers = vec![
        (0, mesh_core::Broker::Kafka),
        (1, mesh_core::Broker::Redis),
        (3, mesh_core::Broker::Bull),
    ];
    index.consumers.push((0, "paid".into()));
    index.consumer_brokers = vec![(0, mesh_core::Broker::Nats)];
    index.member_sites = vec![
        mesh_parsers::MemberSite {
            producer: true,
            pair: 3,
            node: None,
            queue: true,
        },
        mesh_parsers::MemberSite {
            producer: false,
            pair: 0,
            node: None,
            queue: true,
        },
    ];
    index.apply_placeholder_policy(mesh_core::PlaceholderDefaults::Keep);
    assert_eq!(topics(&index.producers), ["orders", "JobQueue.EMAIL"]);
    assert_eq!(
        index.producer_brokers,
        [(0, mesh_core::Broker::Redis), (1, mesh_core::Broker::Bull)]
    );
    assert_eq!(index.consumer_brokers, [(0, mesh_core::Broker::Nats)]);
    assert_eq!(index.member_sites[0].pair, 1);
    assert_eq!(index.member_sites[1].pair, 0);
    assert_eq!(index.credential_topics_refused, 2);
    index.apply_placeholder_policy(mesh_core::PlaceholderDefaults::Keep);
    assert_eq!(index.credential_topics_refused, 2, "idempotent");
}

#[test]
fn an_asyncapi_channel_leaves_no_copy_in_the_synthesized_signature() {
    let index = extract(
        "svc/asyncapi.yaml",
        "asyncapi: 2.6.0\nchannels:\n  'DSN':\n    publish: {}\n  orders.created:\n    publish: {}\ntopics:\n  - 'DSN'\n",
    );
    assert_eq!(index.credential_topics_refused, 2);
    assert_eq!(topics(&index.producers), ["orders.created"]);
    // Signatures included: this one is built by the reader, it is not source text.
    let stored = serde_json::to_string(&index).expect("serializable");
    assert!(!stored.to_ascii_lowercase().contains(MARK), "{stored}");
    assert!(stored.contains("channel orders.created"), "{stored}");
}

#[test]
fn a_scheme_less_dsn_given_to_a_generic_send_is_refused_and_counted() {
    // `user:pw@host/db` has an `@` like an email address, but it is a credential: it must reach
    // the refusal counter, not vanish as "not a topic".
    let dsn = ["svc:", MARK, "@db.internal/orders"].concat();
    let source = format!(
        "from kafka import KafkaProducer\ndef a(bus):\n    bus.send(\"{dsn}\", b\"x\")\n    bus.send(\"orders.created\", b\"x\")\n"
    );
    let index = extract("svc/app/b.py", &source);
    assert_eq!(index.credential_topics_refused, 1);
    assert_eq!(topics(&index.producers), &["orders.created"]);
    assert!(!without_source_text(index).contains(MARK));
}

#[test]
fn a_credential_url_given_to_a_generic_send_is_counted_without_a_broker_import() {
    let dsn = ["postgres://svc:", MARK, "@db/x"].concat();
    let source = format!(
        "def a(bus):\n    bus.send(\"{dsn}\", b\"x\")\n    bus.send(\"ops@example.com\", b\"x\")\n"
    );
    let index = extract("svc/app/c.py", &source);
    assert_eq!(index.credential_topics_refused, 1);
    assert!(index.producers.is_empty());
    assert!(!without_source_text(index).contains(MARK));
}
