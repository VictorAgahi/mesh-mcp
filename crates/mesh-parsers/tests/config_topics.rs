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

/// CPU seconds of this thread (wall time is useless on a loaded machine; elsewhere wall time).
fn cpu_seconds() -> f64 {
    #[cfg(unix)]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `ts` is a valid out-pointer for the whole call.
        if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) } == 0 {
            return ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9;
        }
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// CPU seconds `index` takes on the file `make(n)` builds, best of two.
fn index_seconds(make: &dyn Fn(usize) -> String, n: usize) -> (f64, FileIndex) {
    let code = make(n);
    assert!(
        code.len() < 384 * 1024,
        "{} bytes is over the file cap",
        code.len()
    );
    let mut best = f64::MAX;
    let mut last = None;
    for _ in 0..2 {
        let started = cpu_seconds();
        let fi = index("svc/hostile.py", &code);
        best = best.min(cpu_seconds() - started);
        last = Some(fi);
    }
    (best, last.unwrap())
}

/// Doubling a hostile input must cost less than three times as much (a quadratic walk costs four).
fn assert_scales_linearly(make: &dyn Fn(usize) -> String, n: usize) -> FileIndex {
    let (small, _) = index_seconds(make, n);
    let (large, fi) = index_seconds(make, 2 * n);
    assert!(
        large < 3.0 * small.max(0.05),
        "n={n}: {small:.3}s, n={}: {large:.3}s",
        2 * n
    );
    fi
}

const HOSTILE_HEAD: &str = "from confluent_kafka import Producer\nTOPIC = 'mod-a'\n";

/// Hostile shapes under the 384 KB file cap: the cost of the scope walk grows linearly. One
/// function with thousands of sites, one with thousands of bindings and thousands of nested
/// functions, thousands of small functions, and thousands of module assignments read by name.
#[test]
fn python_scope_walk_scales_linearly_on_hostile_files() {
    // One huge function: every site reads its single local.
    let fi = assert_scales_linearly(
        &|n| {
            let mut s =
                format!("{HOSTILE_HEAD}def huge():\n    TOPIC = 'loc-b'\n    p = Producer({{}})\n");
            s.extend((0..n).map(|_| "    p.produce(TOPIC, b'x')\n    x = 1\n    y = 2\n"));
            s
        },
        1500,
    );
    assert!(!fi.producers.is_empty() && fi.producers.iter().all(|(_, t)| t.as_str() == "loc-b"));

    // n locals, then n nested functions: nesting must not copy the enclosing bindings.
    let fi = assert_scales_linearly(
        &|n| {
            let mut s = format!("{HOSTILE_HEAD}def outer():\n");
            s.extend((0..n).map(|k| format!("    v{k} = 'x'\n")));
            s.extend((0..n).map(|k| format!("    def g{k}(): pass\n")));
            s.push_str("    Producer({}).produce(TOPIC, b'x')\n");
            s
        },
        2000,
    );
    assert_eq!(recorded(&fi), vec![p("mod-a")]);

    // Many small functions, half of them shadowing the module name.
    let fi = assert_scales_linearly(
        &|n| {
            let mut s = String::from(HOSTILE_HEAD);
            for i in 0..n {
                let name = if i % 2 == 0 { "TOPIC" } else { "other" };
                s.push_str(&format!(
                    "def f{i}(a, b):\n    {name} = 'loc{i}'\n    Producer({{}}).produce(TOPIC, b'x')\n"
                ));
            }
            s
        },
        800,
    );
    let topics: std::collections::BTreeSet<&str> =
        fi.producers.iter().map(|(_, t)| t.as_str()).collect();
    assert!(topics.contains("mod-a") && !topics.contains("loc1"));

    // Many module-level assignments, each site reading one of them by name.
    assert_scales_linearly(
        &|n| {
            let mut s = String::from(HOSTILE_HEAD);
            s.extend((0..n).map(|k| format!("T{k} = 'topic-{k}'\n")));
            s.push_str("def send():\n    p = Producer({})\n");
            s.extend((0..n).map(|k| format!("    p.produce(T{k}, b'x')\n")));
            s
        },
        1500,
    );
}

/// A local string names a topic only where one is named (a `topic=` keyword, a second argument,
/// a claimed client, `subscribe`): `send(msg)` sends `msg`. The value must be one name-shaped
/// token, and neither the local nor the module constant may be credential-named.
#[test]
fn python_local_literals_are_topics_only_where_a_topic_is_named() {
    let token_name = ["api", "_token"].concat();
    let token_value = ["tok", "-", "abc123"].concat();
    let module_secret = ["SECRET", "_NAME"].concat();
    let code = format!(
        "from confluent_kafka import Producer, Consumer\n\
         {module_secret} = 'sec-mod'\n\
         TRIPLE = \"\"\"mod-trip\"\"\"\n\
         def payload_send(ws):\n\
         \x20   msg = 'hello'\n\
         \x20   ws.send(msg)\n\
         def payload_data(ws):\n\
         \x20   data = 'ping'\n\
         \x20   ws.send(data)\n\
         def payload_publish(bus):\n\
         \x20   event = 'user_created'\n\
         \x20   bus.publish(event)\n\
         def payload_sql(x):\n\
         \x20   sql = 'SELECT 1'\n\
         \x20   x.produce(sql)\n\
         def spaced(x):\n\
         \x20   topic = 'has space'\n\
         \x20   x.produce(topic, b'v')\n\
         def two_args(x):\n\
         \x20   out_topic = 'orders-out'\n\
         \x20   x.produce(out_topic, b'v')\n\
         def keyword(x):\n\
         \x20   t = 'kw-topic'\n\
         \x20   x.send(topic=t)\n\
         def claimed():\n\
         \x20   pr = Producer({{}})\n\
         \x20   t = 'claimed-one'\n\
         \x20   pr.send(t)\n\
         def listen(c):\n\
         \x20   t = 'sub-topic'\n\
         \x20   c.subscribe(t)\n\
         def credential(ws):\n\
         \x20   {token_name} = '{token_value}'\n\
         \x20   ws.send({token_name}, b'v')\n\
         def module_credential(ws):\n\
         \x20   ws.send({module_secret}, b'v')\n\
         def triple(x):\n\
         \x20   topic = \"\"\"trip\"\"\"\n\
         \x20   x.produce(topic, b'v')\n\
         def module_triple(x):\n\
         \x20   x.produce(TRIPLE, b'v')\n\
         def unpacked(g, x):\n\
         \x20   TOPIC = 'unp'\n\
         \x20   with g() as (TOPIC, other):\n\
         \x20       x.produce(TOPIC, b'v')\n"
    );
    let fi = index("svc/payload.py", &code);
    assert_eq!(
        recorded(&fi),
        vec![
            c("sub-topic"),
            p("claimed-one"),
            p("kw-topic"),
            p("mod-trip"),
            p("orders-out"),
            p("trip"),
        ],
        "{:?}",
        recorded(&fi)
    );
    // The canary never reaches the index, whatever the role.
    assert!(!format!("{:?}", fi.producers).contains(&token_value));
}

/// With several arguments the first may be the payload (`q.send(value, key)`): a local counts
/// only if its own name says topic, unless the receiver is a claimed client or `topic=` is the
/// only argument. Credential-named constants are no topics, except a name that ends in a topic
/// word and holds a name (`PASSWORD_RESET_TOPIC`); a secret-shaped value never is.
#[test]
fn python_two_argument_sends_need_a_topic_named_local_and_credential_names_are_split() {
    let canary = ["tok", "_", "abc123"].concat();
    let api_token = ["API", "_TOKEN"].concat();
    let code = format!(
        "from confluent_kafka import Producer\n\
         {api_token} = '{canary}'\n\
         PASSWORD_RESET_TOPIC = 'password-reset'\n\
         ROUTING_KEY = 'orders.created'\n\
         KEY_EVENTS = 'key-events'\n\
         def payload_pos(q):\n\
         \x20   value = 'hello'\n\
         \x20   q.send(value, b'k')\n\
         def payload_kw(q):\n\
         \x20   value = 'hello2'\n\
         \x20   q.send(value, key=b'k')\n\
         def named_pos(q):\n\
         \x20   queue = 'named-pos'\n\
         \x20   q.send(queue, b'k')\n\
         def named_suffix(q):\n\
         \x20   out_stream = 'named-suffix'\n\
         \x20   q.send(out_stream, key=b'k')\n\
         def claimed_payload_name():\n\
         \x20   pr = Producer({{}})\n\
         \x20   value = 'claimed-two'\n\
         \x20   pr.send(value, b'k')\n\
         def module_credential_topics(q):\n\
         \x20   q.send(PASSWORD_RESET_TOPIC, b'v')\n\
         \x20   q.send(ROUTING_KEY, b'v')\n\
         \x20   q.send(KEY_EVENTS, b'v')\n\
         \x20   q.send({api_token}, b'v')\n\
         def local_credential_topic(q):\n\
         \x20   password_reset_topic = 'pw-local'\n\
         \x20   q.send(password_reset_topic, b'v')\n\
         def local_secret_value(q):\n\
         \x20   token_topic = '{canary}'\n\
         \x20   q.send(token_topic, b'v')\n\
         def local_credential_name(q):\n\
         \x20   api_key = 'key-local'\n\
         \x20   q.send(api_key, b'v')\n"
    );
    let fi = index("svc/two.py", &code);
    assert_eq!(
        recorded(&fi),
        vec![
            p("claimed-two"),
            p("key-events"),
            p("named-pos"),
            p("named-suffix"),
            p("orders.created"),
            p("password-reset"),
            p("pw-local"),
        ],
        "{:?}",
        recorded(&fi)
    );
    assert!(!format!("{:?}", fi.producers).contains(&canary));
}

/// A credential-named constant or local ending in a topic word (`SECRET_KEY_STREAM`) is kept only
/// for a plain name: a random letters-only, mixed-case or base62 value never reaches the index.
#[test]
fn python_credential_named_topic_constants_never_hold_a_random_value() {
    let letters40 = ["qZkWvXrTbN", "mLpHsDjFgC", "yAeUoIxBnM", "wQtRzPlKjV"].concat();
    let letters24 = ["aBcDeFgHiJ", "kLmNoPqRsT", "uVwX"].concat();
    let base62 = ["q9ZkWv3XrT", "bNm7LpHsDj", "Fg1CyAe5Uo", "Ix8BnMw2Qt"].concat();
    let dashed = format!("jobs-{letters24}");
    let prefixed = ["ghp", "_", "orders"].concat();
    let secrets = [&letters40, &letters24, &base62, &dashed, &prefixed];
    let mut code = String::from("from confluent_kafka import Producer\n");
    for (i, v) in secrets.iter().enumerate() {
        code += &format!("SECRET_KEY_STREAM{i} = '{v}'\n");
        code += &format!("SECRET_KEY_STREAM_{i} = '{v}'\n");
        code += &format!(
            "def local{i}(q):\n    secret_stream = '{v}'\n    q.send(secret_stream, b'v')\n\
             def module{i}(q):\n    q.send(SECRET_KEY_STREAM_{i}, b'v')\n"
        );
    }
    code += "PASSWORD_RESET_TOPIC = 'password-reset'\n\
             def kept(q):\n    q.send(PASSWORD_RESET_TOPIC, b'v')\n";
    let fi = index("svc/secret.py", &code);
    assert_eq!(
        recorded(&fi),
        vec![p("password-reset")],
        "{:?}",
        recorded(&fi)
    );
    let dump = format!("{:?}", fi.producers);
    assert!(secrets.iter().all(|v| !dump.contains(v.as_str())));
}

/// A local whose name holds a topic word anywhere (`topic_name`, `topicId`, `ordersTopicId`,
/// `TOPIC_NAME`) names the topic of a multi-argument send; a payload name does not.
#[test]
fn python_two_argument_sends_accept_a_topic_word_anywhere_in_the_local_name() {
    let code = "from confluent_kafka import Producer\n\
         class S:\n\
         \x20   def a(self):\n\
         \x20       topic_name = 'a-orders'\n\
         \x20       self.producer.send(topic_name, b'v')\n\
         \x20   def b(self, producer, v):\n\
         \x20       topic_id = 'e-orders'\n\
         \x20       producer.produce(topic_id, v)\n\
         \x20   def c(self, producer):\n\
         \x20       topicName = 'camel-one'\n\
         \x20       producer.produce(topicName, b'v')\n\
         \x20   def d(self, producer):\n\
         \x20       ordersTopicId = 'camel-two'\n\
         \x20       producer.produce(ordersTopicId, b'v')\n\
         \x20   def e(self, producer):\n\
         \x20       TOPIC_NAME = 'upper-one'\n\
         \x20       producer.produce(TOPIC_NAME, b'v')\n\
         \x20   def f(self, producer):\n\
         \x20       routing_key = 'rk.one'\n\
         \x20       producer.produce(routing_key, b'v')\n\
         \x20   def payloads(self, producer, k):\n\
         \x20       value = 'no-value'\n\
         \x20       msg = 'no-msg'\n\
         \x20       payload = 'no-payload'\n\
         \x20       data = 'no-data'\n\
         \x20       body = 'no-body'\n\
         \x20       key = 'no-key'\n\
         \x20       producer.produce(value, k)\n\
         \x20       producer.produce(msg, k)\n\
         \x20       producer.produce(payload, k)\n\
         \x20       producer.produce(data, k)\n\
         \x20       producer.produce(body, k)\n\
         \x20       producer.produce(key, k)\n";
    let fi = index("svc/words.py", code);
    assert_eq!(
        recorded(&fi),
        vec![
            p("a-orders"),
            p("camel-one"),
            p("camel-two"),
            p("e-orders"),
            p("rk.one"),
            p("upper-one"),
        ],
        "{:?}",
        recorded(&fi)
    );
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
