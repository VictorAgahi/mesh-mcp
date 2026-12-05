//! 9.0 T23: one rule for the default of a `${KEY:default}` topic, for every broker and language.
//! `strip` (the default) turns it into the unresolved `${KEY}`; `keep` may use a default that is a
//! name, never a credential-shaped one, and never under a credential-shaped key.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{
    ConfigEntry, ConfigValues, ContractGraph, EdgeConfidence, EdgeKind, MemberTable,
    PlaceholderDefaults,
};
use mesh_parsers::languages::{ExtractConfig, PolyglotIndexer};
use mesh_parsers::FileIndex;
use std::path::Path;

fn cfg(keep: bool) -> ExtractConfig {
    ExtractConfig {
        placeholder_defaults: if keep {
            PlaceholderDefaults::Keep
        } else {
            PlaceholderDefaults::Strip
        },
        ..ExtractConfig::default()
    }
}

fn extract(file: &str, code: &str, keep: bool) -> FileIndex {
    let fi = PolyglotIndexer::extract_with_config(Path::new(file), code, 0, &cfg(keep));
    assert!(!fi.parse_failed, "{file} must parse");
    fi
}

/// Sorted topics (producers and consumers) of a file index.
fn topics(fi: &FileIndex) -> Vec<String> {
    let mut out: Vec<String> = fi
        .producers
        .iter()
        .chain(&fi.consumers)
        .map(|(_, t)| t.to_string())
        .collect();
    out.sort();
    out
}

/// `(confidence, hub name)` of every topic edge of `fi` folded against `entries`, sorted.
fn fold(fi: FileIndex, entries: &[(&str, &str)]) -> Vec<(EdgeConfidence, String)> {
    let mut config = ConfigValues::default();
    config.set_file(
        Path::new("application.yml"),
        entries
            .iter()
            .map(|(k, v)| ConfigEntry {
                key: (*k).into(),
                value: (*v).into(),
                weak: false,
            })
            .collect(),
    );
    config.rebuild();
    let mut g = ContractGraph::new();
    fi.apply_with(&mut g, &config, &MemberTable::default());
    g.reconcile_edges();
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
            (e.confidence, g.get_node(hub).unwrap().name.to_string())
        })
        .collect();
    out.sort_by(|a, b| a.1.cmp(&b.1));
    out
}

const KAFKA_JAVA: &str = "package a;\npublic class Svc {\n  @KafkaListener(topics = \"${k:orders.created}\")\n  public void on(String m) {}\n}\n";
const KAFKA_KOTLIN: &str = "package a\nclass Svc {\n  @KafkaListener(topics = [\"\\${k:orders.created}\"])\n  fun on(m: String) {}\n}\n";
const RABBIT_JAVA: &str = "package a;\nimport org.springframework.amqp.rabbit.annotation.RabbitListener;\npublic class Svc {\n  @RabbitListener(queues = \"${q:orders.queue}\")\n  public void on(String m) {}\n}\n";
const JMS_JAVA: &str = "package a;\nimport org.springframework.jms.annotation.JmsListener;\npublic class Svc {\n  @JmsListener(destination = \"${d:orders.dest}\")\n  public void on(String m) {}\n}\n";

#[test]
fn strip_turns_a_kafka_rabbit_and_jms_default_into_the_unresolved_key() {
    for (file, code, key, default) in [
        ("src/Svc.java", KAFKA_JAVA, "${k}", "orders.created"),
        ("src/Svc.java", RABBIT_JAVA, "${q}", "orders.queue"),
        ("src/Svc.java", JMS_JAVA, "${d}", "orders.dest"),
    ] {
        let fi = extract(file, code, false);
        assert_eq!(topics(&fi), vec![key.to_string()], "{file}: {code}");
        assert!(
            !format!("{fi:?}").contains(default),
            "{default} reached the file index"
        );
        // Folded against nothing: the placeholder stays visible and heuristic, no default name.
        assert_eq!(
            fold(fi, &[]),
            vec![(EdgeConfidence::Heuristic, key.to_string())]
        );
    }
}

#[test]
fn strip_and_keep_apply_to_kotlin_too() {
    // The Kotlin extractor records the escape of `\${` as written; the rule still applies.
    let stripped = extract("src/Svc.kt", KAFKA_KOTLIN, false);
    assert_eq!(topics(&stripped), vec!["\\${k}".to_string()]);
    assert!(!format!("{stripped:?}").contains("orders.created"));
    let kept = extract("src/Svc.kt", KAFKA_KOTLIN, true);
    assert_eq!(topics(&kept), vec!["\\${k:orders.created}".to_string()]);
}

#[test]
fn strip_resolves_a_key_the_projects_own_configuration_holds() {
    let fi = extract("src/Svc.java", KAFKA_JAVA, false);
    assert_eq!(
        fold(fi, &[("k", "from.yml")]),
        vec![(EdgeConfidence::Exact, "from.yml".to_string())]
    );
}

#[test]
fn strip_drops_credential_shaped_and_plain_secret_defaults_everywhere() {
    let pw = ["hunter2", "prod"].join("-");
    let bearer = ["Bearer", "ZZCANARY"].join("_");
    let url = format!("postgres://u:{}@h/x", "pwcanary");
    for default in [&pw, &bearer, &url] {
        let java = format!(
            "package a;\nimport org.springframework.amqp.rabbit.annotation.RabbitListener;\nimport org.springframework.jms.annotation.JmsListener;\npublic class Svc {{\n  @KafkaListener(topics = \"${{k:{default}}}\")\n  public void on(String m) {{}}\n  @RabbitListener(queues = \"${{q:{default}}}\")\n  public void r(String m) {{}}\n  @JmsListener(destination = \"${{d:{default}}}\")\n  public void j(String m) {{}}\n}}\n"
        );
        let go = format!(
            "package main\nimport \"github.com/nats-io/nats.go\"\nfunc run(nc *nats.Conn) {{\n\tnc.Publish(\"${{g:{default}}}\", nil)\n}}\n"
        );
        let py = format!(
            "import os\nimport redis\nr = redis.Redis()\ndef run():\n    r.publish(os.getenv(\"P\", \"{default}\"), \"x\")\n"
        );
        let ts = format!(
            "import {{ Kafka }} from 'kafkajs';\nconst producer = new Kafka({{ brokers: ['b'] }}).producer();\nexport async function run() {{\n  await producer.send({{ topic: process.env.T ?? '{default}' }});\n}}\n"
        );
        for (file, code) in [
            ("src/Svc.java", java),
            ("svc/main.go", go),
            ("svc/app.py", py),
            ("svc/a.ts", ts),
        ] {
            for keep in [false, true] {
                let fi = extract(file, &code, keep);
                assert!(!topics(&fi).is_empty(), "{file} keep={keep}: no site read");
                let dump = format!("{fi:?}").to_ascii_lowercase();
                for canary in ["hunter2", "zzcanary", "pwcanary"] {
                    assert!(
                        !dump.contains(canary),
                        "{file} keep={keep}: {canary}: {dump}"
                    );
                }
            }
        }
    }
}

#[test]
fn strip_applies_to_go_python_and_typescript_too() {
    let go = "package main\nimport \"github.com/nats-io/nats.go\"\nfunc run(nc *nats.Conn) {\n\tnc.Publish(\"${g:orders.go}\", nil)\n}\n";
    let py = "import os\nimport redis\nr = redis.Redis()\ndef run():\n    r.publish(os.getenv(\"P\", \"orders.py\"), \"x\")\n";
    let ts = "import { Kafka } from 'kafkajs';\nconst producer = new Kafka({ brokers: ['b'] }).producer();\nexport async function run() {\n  await producer.send({ topic: process.env.T ?? 'orders.ts' });\n}\n";
    for (file, code, key) in [
        ("svc/main.go", go, "${g}"),
        ("svc/app.py", py, "${P}"),
        ("svc/a.ts", ts, "${T}"),
    ] {
        let fi = extract(file, code, false);
        assert_eq!(topics(&fi), vec![key.to_string()], "{file}");
    }
}

#[test]
fn keep_turns_a_plain_default_into_a_heuristic_name_for_every_broker() {
    for (file, code, key, default) in [
        (
            "src/Svc.java",
            KAFKA_JAVA,
            "${k:orders.created}",
            "orders.created",
        ),
        (
            "src/Svc.java",
            RABBIT_JAVA,
            "${q:orders.queue}",
            "orders.queue",
        ),
        ("src/Svc.java", JMS_JAVA, "${d:orders.dest}", "orders.dest"),
    ] {
        let fi = extract(file, code, true);
        assert_eq!(topics(&fi), vec![key.to_string()], "{file}");
        assert_eq!(
            fold(fi, &[]),
            vec![(EdgeConfidence::Heuristic, default.to_string())],
            "{file}"
        );
    }
    let go = "package main\nimport \"github.com/nats-io/nats.go\"\nfunc run(nc *nats.Conn) {\n\tnc.Publish(\"${g:orders.go}\", nil)\n}\n";
    let fi = extract("svc/main.go", go, true);
    assert_eq!(topics(&fi), vec!["${g:orders.go}".to_string()]);
}

#[test]
fn keep_still_lets_the_projects_own_value_win_over_the_default() {
    let fi = extract("src/Svc.java", KAFKA_JAVA, true);
    let got = fold(fi, &[("k", "from.yml")]);
    assert!(
        got.iter()
            .any(|(c, n)| *c == EdgeConfidence::Exact && n == "from.yml"),
        "{got:?}"
    );
}

#[test]
fn keep_drops_url_userinfo_token_defaults_and_credential_shaped_keys() {
    let token = format!("sk_{}_{}", "live", "ABCDEF0123456789");
    let java = |key: &str, default: &str| {
        format!(
            "package a;\npublic class Svc {{\n  @KafkaListener(topics = \"${{{key}:{default}}}\")\n  public void on(String m) {{}}\n}}\n"
        )
    };
    for (key, default, expected) in [
        ("k", "https://h/x", "${k}"),
        ("k", "u:pw@h", "${k}"),
        ("k", token.as_str(), "${k}"),
        ("k", "hunter2-prod", "${k}"),
        ("DB_PASSWORD", "orders.created", "${DB_PASSWORD}"),
        ("app.api-key", "orders.created", "${app.api-key}"),
        ("k", "orders.created", "${k:orders.created}"),
    ] {
        let fi = extract("src/Svc.java", &java(key, default), true);
        assert_eq!(topics(&fi), vec![expected.to_string()], "{key}:{default}");
    }
}
