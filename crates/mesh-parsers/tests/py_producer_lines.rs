//! 9.0 T104c: a Python producer (`.delay`, `.apply_async`, a Kafka-shaped `produce`) is a node of
//! its own at the line of the method token, not the enclosing function. Hand-written Python with
//! invented names, through the real dispatch (`PolyglotIndexer`).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::NodeKind;
use mesh_parsers::languages::PolyglotIndexer;
use mesh_parsers::FileIndex;
use std::path::Path;

fn extract(path: &str, code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new(path), code, 0);
    assert!(!fi.parse_failed, "must parse");
    fi
}

/// `(topic, node name, node kind, node line)` of each producer, sorted.
fn producers(fi: &FileIndex) -> Vec<(String, String, NodeKind, usize)> {
    let mut v: Vec<_> = fi
        .producers
        .iter()
        .map(|(i, t)| {
            let n = &fi.nodes[*i];
            (t.to_string(), n.name.to_string(), n.kind, n.line_start)
        })
        .collect();
    v.sort_by_key(|p| p.3);
    v
}

// line 1 import, 3 decorator, 4 task, 7 queue_harvest def, 13 apply_async, 15 delay
const TWO_CALLS: &str = "from celery import shared_task

@shared_task
def ripen(n):
    pass

def queue_harvest(a):
    a = 1
    a = 2
    a = 3
    a = 4
    a = 5
    ripen.apply_async(args=[1])

    ripen.delay(2)
";

#[test]
fn each_celery_call_is_a_queue_node_at_the_token_line() {
    let fi = extract("src/farm/tasks.py", TWO_CALLS);
    assert_eq!(
        producers(&fi),
        vec![
            ("ripen".into(), "ripen".into(), NodeKind::Queue, 13),
            ("ripen".into(), "ripen".into(), NodeKind::Queue, 15),
        ]
    );
    // The consumer stays on the task function (line 4, its def).
    let consumers: Vec<_> = fi
        .consumers
        .iter()
        .map(|(i, t)| (t.to_string(), fi.nodes[*i].kind, fi.nodes[*i].line_start))
        .collect();
    assert_eq!(consumers, vec![("ripen".to_string(), NodeKind::Queue, 4)]);
}

#[test]
fn a_chained_call_is_at_the_method_token_not_at_the_call_start() {
    // `ripen.s(1)` starts on line 8, the `.apply_async(` token is on line 9.
    let code = "from celery import shared_task

@shared_task
def ripen(n):
    pass

def go():
    ripen.s(1) \\
        .apply_async()
";
    let fi = extract("src/farm/chain.py", code);
    assert_eq!(
        producers(&fi),
        vec![("ripen".into(), "ripen".into(), NodeKind::Queue, 9)]
    );
}

#[test]
fn a_module_level_call_has_its_own_node_and_does_not_borrow_the_first_declaration() {
    let code = "from celery import shared_task

@shared_task
def ripen(n):
    pass

ripen.delay(3)
";
    let fi = extract("src/farm/boot.py", code);
    assert_eq!(
        producers(&fi),
        vec![("ripen".into(), "ripen".into(), NodeKind::Queue, 7)]
    );
}

#[test]
fn a_kafka_shaped_produce_is_a_stream_node_at_the_token_line() {
    let code = "from kafka import KafkaProducer

def announce(p):
    p.flush()
    p.produce(
        'bloom.seen', b'x'
    )
";
    let fi = extract("src/farm/kafka_out.py", code);
    assert_eq!(
        producers(&fi),
        vec![(
            "bloom.seen".into(),
            "bloom.seen".into(),
            NodeKind::EventStream,
            5
        )]
    );
}

// An app another file defines: the waiting producer gets its node when it links, never before.
#[test]
fn a_waiting_producer_gets_its_call_node_only_when_the_app_is_proven() {
    let tasks = "from .conf import app

@app.task
def ripen(n):
    pass

def go():
    pass
    pass
    pass
    pass
    ripen.delay(1)
";
    let mut fi = extract("w/farm/tasks.py", tasks);
    assert!(fi.producers.is_empty(), "nothing before the link");
    let before = fi.nodes.len();
    // The app is not defined by any file: no site, no node.
    fi.link_celery(
        &mesh_core::CeleryTable::default(),
        Path::new("w/farm/tasks.py"),
    );
    assert_eq!(fi.nodes.len(), before);
    assert!(fi.producers.is_empty());

    let mut fi = extract("w/farm/tasks.py", tasks);
    let conf = extract(
        "w/farm/conf.py",
        "from celery import Celery\napp = Celery(\"farm\")\n",
    );
    let mut table = mesh_core::CeleryTable::default();
    table.set_file(
        Path::new("w/farm/conf.py"),
        mesh_core::CeleryFile::from_source(&conf.celery),
    );
    fi.link_celery(&table, Path::new("w/farm/tasks.py"));
    assert_eq!(
        producers(&fi),
        vec![("ripen".into(), "ripen".into(), NodeKind::Queue, 12)]
    );
}

#[test]
fn a_non_celery_delay_and_a_subscribe_are_unchanged() {
    // `delay` on something that is no task is no producer (no node); a consumer stays on its
    // function.
    let code = "from kafka import KafkaConsumer

def listen(c):
    c.subscribe(['bloom.seen'])
    timer.delay(5)
";
    let fi = extract("src/farm/listen.py", code);
    assert!(fi.producers.is_empty(), "{:?}", fi.producers);
    assert_eq!(fi.consumers.len(), 1);
    assert_eq!(fi.nodes[fi.consumers[0].0].name.as_str(), "listen");
    assert_eq!(fi.nodes.len(), 1);
}

/// `diff_mesh` names a site by its owner: a publish inside a Celery task (a `Queue` node) is the
/// task's, never `<top level>`; two call sites of one line are not each other's owner.
#[test]
fn the_owner_of_a_publish_inside_a_task_is_the_task() {
    let code = "from celery import shared_task

@shared_task
def ripen(n):
    pass

@shared_task
def pick(n):
    ripen.delay(n); ripen.delay(n + 1)

def plain(n):
    ripen.delay(n)

ripen.delay(0)
";
    let mut g = mesh_core::ContractGraph::new();
    let path = Path::new("/w/tasks.py");
    extract("/w/tasks.py", code).apply(&mut g);
    g.reconcile_edges();
    let mut owners: Vec<(usize, String)> = g
        .event_sites_in(&[path])
        .into_iter()
        .filter(|s| s.producer)
        .map(|s| (s.line, s.owner.to_string()))
        .collect();
    owners.sort();
    assert_eq!(
        owners,
        vec![
            (9, "pick".to_string()),
            (12, "plain".to_string()),
            (14, "<top level>".to_string()),
        ]
    );
}

/// The owner of a publish inside a `basic_consume` callback is the function around it, never the
/// consumed queue's node.
#[test]
fn the_owner_of_a_publish_in_a_consume_callback_is_the_function() {
    let code = "import pika

channel = pika.BlockingConnection(pika.ConnectionParameters(\"localhost\")).channel()


def start():
    channel.basic_consume(
        queue=\"bales.in\",
        on_message_callback=lambda ch, m, p, body: channel.basic_publish(
            exchange=\"\", routing_key=\"bales.out\", body=body
        ),
    )
";
    let mut g = mesh_core::ContractGraph::new();
    extract("/w/relay.py", code).apply(&mut g);
    g.reconcile_edges();
    let owners: Vec<(bool, String)> = g
        .event_sites_in(&[Path::new("/w/relay.py")])
        .into_iter()
        .map(|s| (s.producer, s.owner.to_string()))
        .collect();
    assert!(owners.contains(&(true, "start".to_string())), "{owners:?}");
}
