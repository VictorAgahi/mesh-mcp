//! 9.0 T6: a topic read from configuration is recorded as a `${key}` placeholder and
//! resolved when the file index is folded; nothing is guessed for an unknown key.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{ConfigEntry, ConfigValues, ContractGraph, EdgeConfidence, EdgeKind};
use mesh_parsers::{FileIndex, PolyglotIndexer};
use std::path::Path;

fn index(file: &str, code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new(file), code, 0);
    assert!(!fi.parse_failed, "{file} must parse");
    fi
}

/// Sorted `(role, topic)` of a file index.
fn recorded(fi: &FileIndex) -> Vec<(char, String)> {
    let mut out: Vec<(char, String)> = fi
        .producers
        .iter()
        .map(|(_, t)| ('P', t.to_string()))
        .chain(fi.consumers.iter().map(|(_, t)| ('C', t.to_string())))
        .collect();
    out.sort();
    out
}

fn p(t: &str) -> (char, String) {
    ('P', t.to_string())
}

fn c(t: &str) -> (char, String) {
    ('C', t.to_string())
}

#[test]
fn typescript_env_and_config_service_reads_become_placeholders() {
    let fi = index(
        "svc/a.ts",
        "import { Kafka } from 'kafkajs';\n\
         const k = new Kafka({ brokers: ['b'] });\n\
         const producer = k.producer();\n\
         const consumer = k.consumer({ groupId: 'g' });\n\
         const TOPIC = process.env.KAFKA_TOPIC;\n\
         const Cfg = { out: process.env['OUT_TOPIC'] };\n\
         export async function run(configService: any) {\n\
           await producer.send({ topic: TOPIC, messages: [] });\n\
           await producer.send({ topic: Cfg.out, messages: [] });\n\
           await consumer.subscribe({ topic: configService.get<string>('IN_TOPIC') });\n\
           await consumer.subscribe({ topic: this.config.getOrThrow('IN2') });\n\
           await consumer.subscribe({ topic: process.env.WITH_DEFAULT ?? 'dflt' });\n\
           await consumer.subscribe({ topic: process.env.WITH_OR || 'dflt2' });\n\
           await consumer.subscribe({ topic: `${process.env.PREFIX}.suffix` });\n\
         }\n",
    );
    assert_eq!(
        recorded(&fi),
        vec![
            c("${IN2}"),
            c("${IN_TOPIC}"),
            c("${PREFIX}.suffix"),
            c("${WITH_DEFAULT}"),
            c("${WITH_OR}"),
            p("${KAFKA_TOPIC}"),
            p("${OUT_TOPIC}"),
        ]
    );
}

#[test]
fn typescript_reads_that_are_not_config_stay_unrecorded() {
    // A parameter, a random call, a `get` on a non-config receiver, a computed key.
    let fi = index(
        "svc/b.ts",
        "import { Kafka } from 'kafkajs';\n\
         const k = new Kafka({ brokers: ['b'] });\n\
         const producer = k.producer();\n\
         export async function run(topic: string, cache: any, key: string) {\n\
           await producer.send({ topic, messages: [] });\n\
           await producer.send({ topic: compute(), messages: [] });\n\
           await producer.send({ topic: cache.get('T'), messages: [] });\n\
           await producer.send({ topic: process.env[key], messages: [] });\n\
         }\n",
    );
    assert!(recorded(&fi).is_empty(), "{:?}", recorded(&fi));
}

#[test]
fn http_routes_never_read_config_placeholders() {
    // `Names::config` is for messaging sites only: a route prefix from `process.env` is
    // not a path.
    let fi = index(
        "svc/c.ts",
        "import { Controller, Get } from '@nestjs/common';\n\
         @Controller(process.env.PREFIX)\n\
         export class C { @Get('x') x() {} }\n",
    );
    assert!(
        fi.nodes.iter().all(|n| !n.name.contains("${") && !n.signature.as_deref().unwrap_or("").contains("${")),
        "{:?}",
        fi.nodes.iter().map(|n| (&n.name, &n.signature)).collect::<Vec<_>>()
    );
}

#[test]
fn go_getenv_and_viper_reads_become_placeholders_never_the_key_itself() {
    let fi = index(
        "svc/main.go",
        "package main\n\
         import (\n\
         \t\"os\"\n\
         \tkafka \"github.com/segmentio/kafka-go\"\n\
         )\n\
         func main() {\n\
         \ttopic := os.Getenv(\"LOCAL_TOPIC\")\n\
         \tw := kafka.NewWriter(kafka.WriterConfig{Topic: os.Getenv(\"PAYMENTS_TOPIC\")})\n\
         \tr := kafka.NewReader(kafka.ReaderConfig{Topic: viper.GetString(\"app.in\")})\n\
         \tx := kafka.NewReader(kafka.ReaderConfig{Topic: topic})\n\
         \t_, _, _ = w, r, x\n\
         }\n",
    );
    let got = recorded(&fi);
    assert!(got.contains(&p("${PAYMENTS_TOPIC}")), "{got:?}");
    assert!(got.contains(&c("${app.in}")), "{got:?}");
    assert!(got.contains(&c("${LOCAL_TOPIC}")), "{got:?}");
    assert!(
        !got.iter()
            .any(|(_, t)| t == "PAYMENTS_TOPIC" || t == "app.in" || t == "LOCAL_TOPIC"),
        "the env key is never a topic: {got:?}"
    );
}

#[test]
fn python_environ_reads_become_placeholders() {
    let fi = index(
        "svc/app.py",
        "import os\n\
         from confluent_kafka import Producer\n\
         TOPIC = os.environ.get('KAFKA_TOPIC', 'orders')\n\
         def send():\n\
         \x20   p = Producer({})\n\
         \x20   p.produce(TOPIC, b'x')\n\
         \x20   p.produce(os.environ['OTHER'], b'y')\n\
         \x20   p.produce(os.getenv('THIRD'), b'z')\n",
    );
    assert_eq!(
        recorded(&fi),
        vec![p("${KAFKA_TOPIC}"), p("${OTHER}"), p("${THIRD}")]
    );
}

#[test]
fn python_config_mapping_reads_become_section_key_placeholders() {
    let fi = index(
        "svc/app.py",
        "from confluent_kafka import Producer, Consumer\n\
         CFG = load_config('x.ini')\n\
         OUT = CFG['kafka-topics']['orders_out']\n\
         IN_A = CFG['kafka-topics']['in_a']\n\
         IN_B = CFG['kafka-topics']['in_b']\n\
         TOPICS = [IN_A, IN_B]\n\
         DECOY = {'t': {'k': 'x'}}\n\
         def run(cfg):\n\
         \x20   p = Producer({})\n\
         \x20   p.produce(OUT, b'x')\n\
         \x20   p.produce(CFG['kafka-topics']['inline'], b'x')\n\
         \x20   p.produce(DECOY['t']['k'], b'x')\n\
         \x20   p.produce(cfg['t']['k'], b'x')\n\
         \x20   p.produce(CFG.get('t', 'dflt'), b'x')\n\
         \x20   c = Consumer({})\n\
         \x20   c.subscribe(TOPICS)\n",
    );
    assert_eq!(
        recorded(&fi),
        vec![
            c("${kafka-topics.in_a}"),
            c("${kafka-topics.in_b}"),
            p("${kafka-topics.inline}"),
            p("${kafka-topics.orders_out}"),
        ]
    );
}

#[test]
fn python_config_mapping_gate_lowercases_options_and_rejects_data_constructors() {
    let fi = index(
        "svc/app.py",
        "import json\n\
         from collections import OrderedDict, defaultdict\n\
         from confluent_kafka import Producer, Consumer\n\
         CFG = ConfigParser()\n\
         MAP = dict(a=1)\n\
         DATA = json.loads('{}')\n\
         OD = OrderedDict()\n\
         DD = defaultdict(dict)\n\
         CONFLICTS = find_conflicts()\n\
         CONFIRMED = confirm_all()\n\
         DYN = Dynaconf(a=1)\n\
         RAW = RawConfigParser()\n\
         MIXED: str\n\
         MIXED = CFG['Topics']['MixedKey']\n\
         LITERALS = ['lit-a', 'lit-b']\n\
         def run():\n\
         \x20   p = Producer({})\n\
         \x20   p.produce(MIXED, b'x')\n\
         \x20   p.produce(MAP['t']['k'], b'x')\n\
         \x20   p.produce(DATA['t']['k'], b'x')\n\
         \x20   p.produce(OD['t']['k'], b'x')\n\
         \x20   p.produce(DD['t']['k'], b'x')\n\
         \x20   p.produce(CONFLICTS['t']['k'], b'x')\n\
         \x20   p.produce(CONFIRMED['t']['k'], b'x')\n\
         \x20   p.produce(DYN['t']['dyn'], b'x')\n\
         \x20   p.produce(RAW['t']['raw'], b'x')\n\
         \x20   Consumer({}).subscribe(LITERALS)\n",
    );
    assert_eq!(
        recorded(&fi),
        vec![
            c("lit-a"),
            c("lit-b"),
            p("${Topics.mixedkey}"),
            p("${t.dyn}"),
            p("${t.raw}")
        ]
    );
}

#[test]
fn python_local_binding_shadows_the_module_topic() {
    let fi = index(
        "svc/shadow.py",
        "from confluent_kafka import Producer, Consumer\n\
         TOPIC = 'mod-a'\n\
         CFG = load_config('x.ini')\n\
         OTHER = 'mod-other'\n\
         TOPICS = ['mod-l1', 'mod-l2']\n\
         def literal():\n\
         \x20   TOPIC = 'loc-b'\n\
         \x20   Producer({}).produce(TOPIC, b'x')\n\
         def computed():\n\
         \x20   TOPIC = build_name()\n\
         \x20   Producer({}).produce(TOPIC, b'x')\n\
         def built(n):\n\
         \x20   TOPIC = f'loc-{n}'\n\
         \x20   Producer({}).produce(TOPIC, b'x')\n\
         def twice(flag):\n\
         \x20   if flag:\n\
         \x20       TOPIC = 'loc-x'\n\
         \x20   else:\n\
         \x20       TOPIC = 'loc-y'\n\
         \x20   Producer({}).produce(TOPIC, b'x')\n\
         def param(TOPIC):\n\
         \x20   Producer({}).produce(TOPIC, b'x')\n\
         def loop(names):\n\
         \x20   for TOPIC in names:\n\
         \x20       Producer({}).produce(TOPIC, b'x')\n\
         def cfg_local():\n\
         \x20   CFG = {'t': {'k': 'v'}}\n\
         \x20   Producer({}).produce(CFG['t']['k'], b'x')\n\
         def list_local():\n\
         \x20   TOPICS = load_names()\n\
         \x20   Consumer({}).subscribe(TOPICS)\n\
         def closure():\n\
         \x20   TOPIC = 'clo-c'\n\
         \x20   def inner():\n\
         \x20       Producer({}).produce(TOPIC, b'x')\n\
         \x20   inner()\n\
         def global_write():\n\
         \x20   global TOPIC\n\
         \x20   TOPIC = 'glo-d'\n\
         \x20   Producer({}).produce(TOPIC, b'x')\n\
         def global_read():\n\
         \x20   TOPIC = 'clo-e'\n\
         \x20   def inner():\n\
         \x20       global TOPIC\n\
         \x20       Producer({}).produce(TOPIC, b'x')\n\
         def untouched():\n\
         \x20   other = 'unrelated'\n\
         \x20   Producer({}).produce(OTHER, b'x')\n\
         \x20   Consumer({}).subscribe(TOPICS)\n",
    );
    assert_eq!(
        recorded(&fi),
        vec![
            c("mod-l1"),
            c("mod-l2"),
            p("clo-c"),
            p("loc-b"),
            p("mod-a"),
            p("mod-other"),
        ]
    );
}

/// Hostile shapes stay linear: one huge function with thousands of sites and a file of
/// thousands of small functions, each under a time bound and under the 384 KB file cap.
#[test]
fn python_local_binding_scan_is_linear_on_hostile_files() {
    let head = "from confluent_kafka import Producer\nTOPIC = 'mod-a'\n";
    let mut big = format!("{head}def huge():\n    TOPIC = 'loc-b'\n    p = Producer({{}})\n");
    while big.len() < 370_000 {
        big.push_str("    p.produce(TOPIC, b'x')\n    x = 1\n    y = 2\n");
    }
    let started = std::time::Instant::now();
    let fi = index("svc/huge.py", &big);
    let took = started.elapsed();
    assert!(!fi.producers.is_empty());
    assert!(fi.producers.iter().all(|(_, t)| t.as_str() == "loc-b"));
    assert!(took.as_secs() < 30, "one huge function took {took:?}");

    let mut many = String::from(head);
    let mut i = 0;
    while many.len() < 370_000 {
        let name = if i % 2 == 0 { "TOPIC" } else { "other" };
        many.push_str(&format!(
            "def f{i}(a, b):\n    {name} = 'loc{i}'\n    Producer({{}}).produce(TOPIC, b'x')\n"
        ));
        i += 1;
    }
    let started = std::time::Instant::now();
    let fi = index("svc/many.py", &many);
    let took = started.elapsed();
    let topics: std::collections::BTreeSet<&str> =
        fi.producers.iter().map(|(_, t)| t.as_str()).collect();
    assert!(
        topics.contains("loc0") && topics.contains("mod-a"),
        "{}",
        topics.len()
    );
    assert!(!topics.contains("loc1"));
    assert!(took.as_secs() < 30, "many functions took {took:?}");
}

#[test]
fn java_value_injected_fields_and_listener_placeholders_are_recorded() {
    let fi = index(
        "src/Svc.java",
        "package a;\n\
         public class Svc {\n\
         \x20 @Value(\"${app.topics.orders}\") private String ordersTopic;\n\
         \x20 @Value(\"${app.topics.dflt:fallback}\") private final String dfltTopic;\n\
         \x20 @KafkaListener(topics = \"${app.topics.in:in.default}\")\n\
         \x20 public void on(String m) {}\n\
         \x20 public void go() { kafkaTemplate.send(ordersTopic, \"x\"); }\n\
         \x20 public void go2() { kafkaTemplate.send(this.dfltTopic, \"y\"); }\n\
         \x20 public void go3() { kafkaTemplate.send(other, \"z\"); }\n\
         }\n",
    );
    assert_eq!(
        recorded(&fi),
        vec![
            c("${app.topics.in}"),
            p("${app.topics.dflt}"),
            p("${app.topics.orders}"),
        ]
    );
}

/// F10: `@Value` fields are scoped to the class that declares them. The same name on a plain
/// field of another class of the same file is not a config read, and a parameter that shadows
/// the field (class `Third`) hides it.
#[test]
fn java_value_fields_are_scoped_to_their_own_class() {
    let fi = index(
        "src/Two.java",
        "package a;\n\
         public class First {\n\
         \x20 @Value(\"${app.topics.orders}\") private String ordersTopic;\n\
         \x20 public void go() { kafkaTemplate.send(ordersTopic, \"x\"); }\n\
         }\n\
         class Second {\n\
         \x20 private String ordersTopic = compute();\n\
         \x20 public void go() { kafkaTemplate.send(ordersTopic, \"y\"); }\n\
         }\n\
         class Third {\n\
         \x20 @Value(\"${app.topics.orders}\") private String ordersTopic;\n\
         \x20 public void shadow(String ordersTopic) { kafkaTemplate.send(ordersTopic, \"z\"); }\n\
         }\n",
    );
    let got = recorded(&fi);
    // Only First: Second has a plain field, Third's send uses its parameter.
    assert_eq!(got, vec![p("${app.topics.orders}")]);
    let lines: Vec<usize> = fi
        .producers
        .iter()
        .map(|(i, _)| fi.nodes[*i].line_start)
        .collect();
    assert_eq!(lines, vec![4], "{lines:?}");
}

/// Round 2: nested type declarations are not part of the enclosing class's `@Value` scope, and a
/// parameter or local with the field's name hides it (`this.name` stays the field).
#[test]
fn java_value_fields_ignore_nested_classes_and_are_hidden_by_parameters_and_locals() {
    let fi = index(
        "src/Nest.java",
        "package a;\n\
         public class Outer {\n\
         \x20 private String topic = compute();\n\
         \x20 public void plainSend() { kafkaTemplate.send(topic, \"a\"); }\n\
         \x20 static class Inner {\n\
         \x20   @Value(\"${inner.topic}\") private String topic;\n\
         \x20   public void innerSend() { kafkaTemplate.send(topic, \"b\"); }\n\
         \x20 }\n\
         }\n\
         class Holder {\n\
         \x20 @Value(\"${cfg.topic}\") private String topic;\n\
         \x20 public void viaField() { kafkaTemplate.send(topic, \"c\"); }\n\
         \x20 public void viaThis(String topic) { kafkaTemplate.send(this.topic, \"d\"); }\n\
         \x20 public void viaParam(String topic) { kafkaTemplate.send(topic, \"e\"); }\n\
         \x20 public void viaLocal() { String topic = compute(); kafkaTemplate.send(topic, \"f\"); }\n\
         }\n",
    );
    let lines: Vec<(usize, String)> = fi
        .producers
        .iter()
        .map(|(i, t)| (fi.nodes[*i].line_start, t.to_string()))
        .collect();
    assert_eq!(
        lines,
        vec![
            (7, "${inner.topic}".to_string()),
            (12, "${cfg.topic}".to_string()),
            (13, "${cfg.topic}".to_string()),
        ],
        "{lines:?}"
    );
}

/// Round 2 / T23: every default is dropped at extraction (the default `strip` rule), a plain one too.
#[test]
fn placeholder_defaults_that_are_not_plain_names_are_dropped_at_extraction() {
    let ts = index(
        "svc/d.ts",
        "import { Kafka } from 'kafkajs';\n\
         const k = new Kafka({ brokers: ['b'] });\n\
         const producer = k.producer();\n\
         export async function run(config: any) {\n\
           await producer.send({ topic: process.env.A ?? 'sk_live_abcdef0123456789xyz' });\n\
           await producer.send({ topic: config.get('B', 'postgres://u:pw@h/x') });\n\
           await producer.send({ topic: process.env.C ?? 'orders.default' });\n\
         }\n",
    );
    assert_eq!(recorded(&ts), vec![p("${A}"), p("${B}"), p("${C}")]);
}

fn entry(key: &str, value: &str, weak: bool) -> ConfigEntry {
    ConfigEntry {
        key: key.into(),
        value: value.into(),
        weak,
    }
}

/// `(kind, confidence, hub name)` of every topic edge of the graph, sorted.
fn edges(g: &ContractGraph) -> Vec<(EdgeKind, EdgeConfidence, String)> {
    let mut out: Vec<_> = g
        .all_edges()
        .iter()
        .filter(|e| matches!(e.kind, EdgeKind::Produces | EdgeKind::Consumes))
        .map(|e| {
            let hub = if e.kind == EdgeKind::Produces {
                e.to
            } else {
                e.from
            };
            (
                e.kind,
                e.confidence,
                g.get_node(hub).unwrap().name.to_string(),
            )
        })
        .collect();
    out.sort_by(|a, b| (format!("{:?}", a.0), &a.2).cmp(&(format!("{:?}", b.0), &b.2)));
    out
}

#[test]
fn folding_resolves_placeholders_against_the_configuration() {
    let code = "package a;\npublic class Svc {\n  @KafkaListener(topics = \"${t}\")\n  public void on(String m) {}\n  @KafkaListener(topics = \"${missing}\")\n  public void off(String m) {}\n  @KafkaListener(topics = \"${missing:fb}\")\n  public void dflt(String m) {}\n}\n";
    let build = |entries: &[ConfigEntry]| {
        let mut config = ConfigValues::default();
        config.set_file(Path::new("application.yml"), entries.to_vec());
        config.rebuild();
        let mut g = ContractGraph::new();
        PolyglotIndexer::extract(Path::new("src/Svc.java"), code, 0).apply_with(
            &mut g,
            &config,
            &mesh_core::MemberTable::default(),
        );
        g.reconcile_edges();
        edges(&g)
    };
    // One value: exact. No value and no default: the placeholder, heuristic, never a guess.
    // A default alone is never a name (T23 `strip`): the same unresolved placeholder.
    assert_eq!(
        build(&[entry("t", "orders", false)]),
        vec![
            (
                EdgeKind::Consumes,
                EdgeConfidence::Heuristic,
                "${missing}".to_string()
            ),
            (
                EdgeKind::Consumes,
                EdgeConfidence::Heuristic,
                "${missing}".to_string()
            ),
            (
                EdgeKind::Consumes,
                EdgeConfidence::Exact,
                "orders".to_string()
            ),
        ]
    );
    // Two values: both, heuristic. A template value alone: heuristic.
    let two = build(&[entry("t", "a", false), entry("t", "b", false)]);
    assert!(two.contains(&(
        EdgeKind::Consumes,
        EdgeConfidence::Heuristic,
        "a".to_string()
    )));
    assert!(two.contains(&(
        EdgeKind::Consumes,
        EdgeConfidence::Heuristic,
        "b".to_string()
    )));
    let weak = build(&[entry("t", "tmpl", true)]);
    assert!(weak.contains(&(
        EdgeKind::Consumes,
        EdgeConfidence::Heuristic,
        "tmpl".to_string()
    )));
}
