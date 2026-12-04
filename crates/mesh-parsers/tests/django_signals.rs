//! 9.0 T104d: Django signals. `@receiver` and `X.connect(h)` consume, `X.send(sender=..)`
//! produces, all in-process; `connect(h)` is anchored on the function `h` names, never on the
//! function that registers it. Hand-written Python, invented names, through the real dispatch.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use mesh_core::{
    Broker, CallReceiver, ContractGraph, FlowBounds, FlowDirection, FlowEntry, NodeKind,
};
use mesh_parsers::{MarkdownFormatter, PolyglotIndexer};
use std::path::{Path, PathBuf};

const FILES: &[(&str, &str)] = &[
    (
        "/w/nursery/signals.py",
        "from django.dispatch import Signal\n\
         \n\
         seedling_moved = Signal()\n\
         tray_washed = Signal()\n\
         bed_rotated = Signal()\n",
    ),
    (
        "/w/nursery/handlers.py",
        "from celery import shared_task\n\
         from django.db.models.signals import post_save\n\
         from django.dispatch import receiver\n\
         from nursery.models import Bed\n\
         \n\
         \n\
         @shared_task\n\
         def label_ready():\n\
         \x20   pass\n\
         \n\
         \n\
         @shared_task\n\
         def audit_logged():\n\
         \x20   pass\n\
         \n\
         \n\
         def tag_bed(sender, **kw):\n\
         \x20   label_ready.delay()\n\
         \n\
         \n\
         def wash_tray(sender, **kw):\n\
         \x20   label_ready.delay()\n\
         \n\
         \n\
         @receiver(post_save, sender=Bed)\n\
         def audit_bed(sender, instance, **kw):\n\
         \x20   audit_logged.delay()\n\
         \n\
         \n\
         @receiver([post_save, bed_rotated])\n\
         def audit_any(sender, **kw):\n\
         \x20   audit_logged.delay()\n",
    ),
    (
        "/w/nursery/apps.py",
        "from celery import shared_task\n\
         from django.apps import AppConfig\n\
         from nursery import handlers\n\
         \n\
         \n\
         @shared_task\n\
         def warm_up():\n\
         \x20   pass\n\
         \n\
         \n\
         class NurseryConfig(AppConfig):\n\
         \x20   def ready(self):\n\
         \x20       from nursery.handlers import tag_bed\n\
         \x20       from nursery.signals import seedling_moved, tray_washed\n\
         \x20       warm_up.delay()\n\
         \x20       seedling_moved.connect(tag_bed)\n\
         \x20       tray_washed.connect(handlers.wash_tray)\n\
         \x20       tray_washed.connect(unknown_fn)\n\
         \n\
         \n\
         @shared_task\n\
         def boot():\n\
         \x20   NurseryConfig().ready()\n",
    ),
    (
        "/w/nursery/moves.py",
        "from django.utils import timezone\n\
         from nursery.signals import seedling_moved, tray_washed\n\
         from nursery.models import Bed\n\
         \n\
         \n\
         def move_bed(b):\n\
         \x20   seedling_moved.send(sender=Bed, bed=b)\n\
         \n\
         \n\
         def wash(b):\n\
         \x20   tray_washed.send_robust(sender=Bed)\n",
    ),
];

fn index(files: &[(&str, &str)]) -> ContractGraph {
    let mut g = ContractGraph::new();
    for (p, text) in files {
        let fi = PolyglotIndexer::extract(Path::new(p), text, 0);
        assert!(!fi.parse_failed, "{p} must parse");
        fi.apply(&mut g);
    }
    g.reconcile_edges();
    g
}

fn trace(g: &ContractGraph, entry: FlowEntry, dir: FlowDirection) -> String {
    let t = g.trace_flow(entry, dir, FlowBounds::default(), &|_| false);
    MarkdownFormatter::format_flow_trace(&t, &[PathBuf::from("/w")], &Default::default(), 0, 0)
}

fn consumes(g: &ContractGraph, topic: &str) -> String {
    trace(g, FlowEntry::Topic(topic), FlowDirection::Forward)
}

#[test]
fn a_connected_handler_is_the_entry_and_the_registering_function_is_never_named() {
    let g = index(FILES);
    let out = consumes(&g, "seedling_moved");
    assert!(out.contains("tag_bed"), "{out}");
    assert!(out.contains("produce `label_ready`"), "{out}");
    // `ready` registers the handler and also publishes (`warm_up`), and a task calls it: it
    // would be the callable around the `connect` line if anything anchored there.
    assert!(g
        .callable_nodes()
        .iter()
        .any(|c| c.name == "NurseryConfig.ready"));
    assert!(
        !out.contains("`ready`") && !out.contains("NurseryConfig"),
        "{out}"
    );
    assert!(!out.contains("warm_up"), "{out}");
    assert!(
        out.contains("[exact]") && out.contains("chain exact"),
        "{out}"
    );
    // The connect line itself (apps.py:16) is the site.
    assert!(out.contains("F1:16"), "{out}");
}

#[test]
fn a_module_attribute_handler_resolves_and_an_unknown_one_anchors_nothing() {
    let g = index(FILES);
    let out = consumes(&g, "tray_washed");
    assert!(out.contains("wash_tray"), "{out}");
    assert!(out.contains("produce `label_ready`"), "{out}");
    // `connect(unknown_fn)` (apps.py:18): a consumer site anchored on no callable.
    let site = g
        .get_nodes_for_file(Path::new("/w/nursery/apps.py"))
        .iter()
        .filter_map(|id| g.get_node(*id))
        .find(|n| n.line_start == 18)
        .expect("the connect(unknown_fn) site");
    assert_eq!(site.name, "tray_washed");
    assert!(g.is_ref_anchored(site));
    assert!(g.site_callables(site).is_empty());
    assert!(g.enclosing_callable(site).is_none());
    // The resolved one, line 17, is anchored on `wash_tray` only.
    let wired = g
        .get_nodes_for_file(Path::new("/w/nursery/apps.py"))
        .iter()
        .filter_map(|id| g.get_node(*id))
        .find(|n| n.line_start == 17)
        .expect("the connect(handlers.wash_tray) site");
    let anchors: Vec<_> = g
        .site_callables(wired)
        .iter()
        .map(|c| c.name.to_string())
        .collect();
    assert_eq!(anchors, vec!["wash_tray".to_string()]);
}

#[test]
fn a_reverse_trace_of_the_handler_publish_reaches_the_sender() {
    let g = index(FILES);
    let out = trace(&g, FlowEntry::Topic("label_ready"), FlowDirection::Reverse);
    assert!(
        out.contains("produce `label_ready` at F1:18, in `tag_bed`"),
        "{out}"
    );
    assert!(
        out.contains("consume `seedling_moved` at F2:16 [exact]"),
        "{out}"
    );
    assert!(
        out.contains("produce `seedling_moved` at F3:7 [exact]"),
        "{out}"
    );
    assert!(
        !out.contains("`ready`") && !out.contains("NurseryConfig"),
        "{out}"
    );
}

#[test]
fn the_registrations_are_recorded_as_entry_references() {
    let fi = PolyglotIndexer::extract(Path::new("/w/nursery/apps.py"), FILES[2].1, 0);
    let got: Vec<_> = fi
        .calls
        .entry_refs
        .iter()
        .map(|r| (r.line, r.callee.to_string(), r.receiver.clone()))
        .collect();
    assert_eq!(
        got,
        vec![
            (16, "tag_bed".to_string(), CallReceiver::ImportedSymbol),
            (
                17,
                "wash_tray".to_string(),
                CallReceiver::Namespace("handlers".into())
            ),
            (18, "unknown_fn".to_string(), CallReceiver::ArgOnly),
        ]
    );
    // The handler's import is kept for the resolver.
    assert!(fi.calls.imports.iter().any(|i| i.local == "tag_bed"));
}

#[test]
fn a_receiver_consumes_its_signal_and_shows_the_sender_in_its_signature() {
    let g = index(FILES);
    let handlers: Vec<_> = g
        .get_nodes_for_file(Path::new("/w/nursery/handlers.py"))
        .iter()
        .filter_map(|id| g.get_node(*id))
        .collect();
    let by = |name: &str| {
        handlers
            .iter()
            .find(|n| n.name == name)
            .unwrap_or_else(|| panic!("{name} missing"))
    };
    let sig = |n: &mesh_core::ContractNode| n.signature.clone().unwrap().to_string();
    assert_eq!(
        sig(by("audit_bed")),
        "django receiver post_save sender=Bed: def audit_bed(sender, instance, **kw):"
    );
    assert_eq!(
        sig(by("audit_any")),
        "django receiver post_save, bed_rotated: def audit_any(sender, **kw):"
    );
    let out = trace(&g, FlowEntry::Handler("audit_bed"), FlowDirection::Forward);
    assert!(out.contains("produce `audit_logged`"), "{out}");
    // The topic is the signal alone: every sender's receiver is listed under `post_save`.
    let topic = consumes(&g, "post_save");
    assert!(topic.contains("audit_bed"), "{topic}");
    assert!(topic.contains("audit_any"), "{topic}");
}

#[test]
fn a_model_signal_has_no_producer_in_user_code() {
    let g = index(FILES);
    let rev = trace(&g, FlowEntry::Topic("post_save"), FlowDirection::Reverse);
    assert!(!rev.contains("moves.py"), "{rev}");
    let fi = PolyglotIndexer::extract(Path::new("/w/nursery/handlers.py"), FILES[1].1, 0);
    assert!(
        fi.producers.iter().all(|(_, t)| t != "post_save"),
        "{:?}",
        fi.producers
    );
}

#[test]
fn every_signal_site_is_in_process() {
    let fi = PolyglotIndexer::extract(Path::new("/w/nursery/apps.py"), FILES[2].1, 0);
    let topics: Vec<_> = fi.consumers.iter().map(|(_, t)| t.to_string()).collect();
    assert!(topics.contains(&"seedling_moved".to_string()), "{topics:?}");
    for (i, (node, topic)) in fi.consumers.iter().enumerate() {
        // The Celery tasks of the file (`warm_up`, `boot`) are not signal sites.
        if fi.nodes[*node].kind != NodeKind::EventStream {
            continue;
        }
        assert!(
            fi.consumer_brokers.contains(&(i, Broker::InProc)),
            "{topic}: {:?}",
            fi.consumer_brokers
        );
        assert_eq!(fi.nodes[*node].kind, NodeKind::EventStream);
    }
    let mv = PolyglotIndexer::extract(Path::new("/w/nursery/moves.py"), FILES[3].1, 0);
    let produced: Vec<_> = mv
        .producers
        .iter()
        .map(|(n, t)| (t.to_string(), mv.nodes[*n].line_start))
        .collect();
    assert_eq!(
        produced,
        vec![
            ("seedling_moved".to_string(), 7),
            ("tray_washed".to_string(), 11)
        ]
    );
    assert!((0..2).all(|i| mv.producer_brokers.contains(&(i, Broker::InProc))));
}

#[test]
fn a_file_without_a_django_import_has_no_signal_sites() {
    let code = "from celery import shared_task\n\
                \n\
                \n\
                @receiver(post_save, sender=Bed)\n\
                def audit_bed(sender, **kw):\n\
                \x20   pass\n\
                \n\
                \n\
                def move(b):\n\
                \x20   seedling_moved.send(sender=Bed, bed=b)\n\
                \x20   seedling_moved.connect(audit_bed)\n";
    let fi = PolyglotIndexer::extract(Path::new("/w/nursery/plain.py"), code, 0);
    assert!(fi.producers.is_empty(), "{:?}", fi.producers);
    assert!(fi.consumers.is_empty(), "{:?}", fi.consumers);
    assert!(fi.calls.entry_refs.is_empty());
}

#[test]
fn only_a_name_that_is_a_signal_gives_a_site() {
    // Positional single argument, in a file that imports django: none of these is a signal.
    let code = "import sqlite3\n\
                import psycopg2\n\
                import websockets\n\
                from django.db import connection\n\
                from django.dispatch import Signal\n\
                \n\
                hub = Signal()\n\
                \n\
                \n\
                def decoys(sock, client, cb, path, dsn, addr, uri, host):\n\
                \x20   sqlite3.connect(path)\n\
                \x20   psycopg2.connect(dsn)\n\
                \x20   sock.connect(addr)\n\
                \x20   websockets.connect(uri)\n\
                \x20   client.connect(host)\n\
                \x20   nats.connect(\"nats://x:4222\")\n\
                \x20   db.connect(host=\"x\", port=1)\n\
                \x20   bus.connect(cb, cb)\n\
                \x20   bus.connect(*cb)\n\
                \x20   self.bus.connect(cb)\n\
                \x20   queue.send(\"payload\")\n\
                \x20   queue.send(b\"payload\", key=1)\n\
                \x20   sock.send(sender=1)\n\
                \x20   hub.send(sender=1)\n\
                \x20   hub.connect(cb)\n";
    let fi = PolyglotIndexer::extract(Path::new("/w/decoys.py"), code, 0);
    let consumers: Vec<_> = fi.consumers.iter().map(|(_, t)| t.to_string()).collect();
    let producers: Vec<_> = fi.producers.iter().map(|(_, t)| t.to_string()).collect();
    // Only `hub`, assigned `Signal()` in the file, is one.
    assert_eq!(consumers, vec!["hub".to_string()]);
    assert_eq!(producers, vec!["hub".to_string()]);
    assert_eq!(fi.calls.entry_refs.len(), 1);
}

#[test]
fn a_name_imported_from_django_or_a_signals_module_is_a_signal() {
    let code = "from django.contrib.auth.signals import user_logged_in\n\
                from shed.signals import pot_filled\n\
                from shed import signals\n\
                from django.db.models import signals as model_signals\n\
                \n\
                \n\
                def wire(cb):\n\
                \x20   user_logged_in.connect(cb)\n\
                \x20   pot_filled.connect(cb)\n\
                \x20   signals.pot_emptied.connect(cb)\n\
                \x20   model_signals.post_delete.connect(cb)\n\
                \x20   post_init.connect(cb)\n";
    let fi = PolyglotIndexer::extract(Path::new("/w/wire.py"), code, 0);
    let mut consumers: Vec<_> = fi.consumers.iter().map(|(_, t)| t.to_string()).collect();
    consumers.sort();
    assert_eq!(
        consumers,
        vec![
            "post_delete",
            "post_init",
            "pot_emptied",
            "pot_filled",
            "user_logged_in"
        ]
    );
}

#[test]
fn a_module_level_connect_is_a_site_with_or_without_a_definition() {
    // No def or class at all: the site still exists.
    let bare = "from django.db.models.signals import post_save\n\
                from shed.handlers import note_pot\n\
                \n\
                post_save.connect(note_pot)\n";
    let fi = PolyglotIndexer::extract(Path::new("/w/shed/wiring.py"), bare, 0);
    let got: Vec<_> = fi
        .consumers
        .iter()
        .map(|(n, t)| (t.to_string(), fi.nodes[*n].line_start))
        .collect();
    assert_eq!(got, vec![("post_save".to_string(), 4)]);
    assert_eq!(fi.calls.entry_refs.len(), 1);
    // A connect before the first def of the file.
    let before = "from django.db.models.signals import post_save\n\
                  from shed.handlers import note_pot\n\
                  \n\
                  post_save.connect(note_pot)\n\
                  \n\
                  \n\
                  def later():\n\
                  \x20   pass\n";
    let fi = PolyglotIndexer::extract(Path::new("/w/shed/wiring2.py"), before, 0);
    let got: Vec<_> = fi
        .consumers
        .iter()
        .map(|(n, t)| (t.to_string(), fi.nodes[*n].line_start))
        .collect();
    assert_eq!(got, vec![("post_save".to_string(), 4)]);
}

#[test]
fn two_connects_on_one_line_each_keep_their_handler() {
    let files = [
        (
            "/w/shed/handlers.py",
            "from celery import shared_task\n\
             \n\
             \n\
             @shared_task\n\
             def potted():\n\
             \x20   pass\n\
             \n\
             \n\
             def on_fill(sender, **kw):\n\
             \x20   potted.delay()\n\
             \n\
             \n\
             def on_empty(sender, **kw):\n\
             \x20   potted.delay()\n",
        ),
        (
            "/w/shed/apps.py",
            "from django.db.models.signals import post_save, post_delete\n\
             from shed.handlers import on_fill, on_empty\n\
             \n\
             \n\
             def ready():\n\
             \x20   post_save.connect(on_fill); post_delete.connect(on_empty)\n\
             \x20   post_save.connect(on_fill); post_save.connect(on_empty)\n",
        ),
    ];
    let g = index(&files);
    let sites: Vec<_> = g
        .get_nodes_for_file(Path::new("/w/shed/apps.py"))
        .iter()
        .filter_map(|id| g.get_node(*id))
        .filter(|n| n.kind == NodeKind::EventStream)
        .collect();
    let anchors = |topic: &str, line: usize| -> Vec<String> {
        sites
            .iter()
            .filter(|n| n.name == topic && n.line_start == line)
            .flat_map(|n| g.site_callables(n))
            .map(|c| c.name.to_string())
            .collect()
    };
    // Two signals on line 6: each site goes to its own handler.
    assert_eq!(anchors("post_save", 6), vec!["on_fill".to_string()]);
    assert_eq!(anchors("post_delete", 6), vec!["on_empty".to_string()]);
    // Two registrations of one signal on line 7: neither anchors the site.
    assert!(anchors("post_save", 7).is_empty());
    assert!(sites
        .iter()
        .filter(|n| n.line_start == 7)
        .all(|n| g.is_ref_anchored(n)));
}

#[test]
fn a_credential_shaped_signal_name_reaches_no_topic_node_or_signature() {
    // Built at runtime: never a key-shaped literal in the source.
    let canary = ["bearer_", "9f8e7d6c5b4a"].concat();
    let code = format!(
        "from django.dispatch import receiver\n\
         from nursery.signals import {canary}\n\
         \n\
         \n\
         @receiver({canary})\n\
         def audit(sender, **kw):\n\
         \x20   pass\n\
         \n\
         \n\
         def move(b, h):\n\
         \x20   {canary}.send(sender=b)\n\
         \x20   {canary}.connect(h)\n"
    );
    let fi = PolyglotIndexer::extract(Path::new("/w/nursery/leak.py"), &code, 0);
    assert!(fi.producers.is_empty(), "{:?}", fi.producers);
    assert!(fi.consumers.is_empty(), "{:?}", fi.consumers);
    assert!(
        fi.credential_topics_refused >= 3,
        "{}",
        fi.credential_topics_refused
    );
    for n in &fi.nodes {
        assert!(!n.name.contains(&canary), "{}", n.name);
        let sig = n.signature.as_deref().unwrap_or_default();
        assert!(!sig.contains(&canary), "{sig}");
    }
}

#[test]
fn an_in_process_handler_is_never_guessed_to_publish_on_kafka() {
    let code = "from django.dispatch import receiver\n\
                from django.db.models.signals import post_save\n\
                from kafka import KafkaProducer\n\
                \n\
                producer = KafkaProducer()\n\
                \n\
                \n\
                @receiver(post_save)\n\
                def audit_bed(sender, **kw):\n\
                \x20   pass\n\
                \n\
                \n\
                def announce(x):\n\
                \x20   producer.send('crate.shipped', x)\n";
    let g = index(&[("/w/nursery/mixed.py", code)]);
    let out = trace(&g, FlowEntry::Topic("post_save"), FlowDirection::Forward);
    assert!(out.contains("1 entry site(s)"), "{out}");
    assert!(!out.contains("crate.shipped"), "{out}");
}
