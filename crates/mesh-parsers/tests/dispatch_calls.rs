//! 9.0 T93: `[[engines.calls.dispatch]]` on hand-written Python. A handler reaches a publish
//! only through a call on a local (`registry.order_closed(..)`) and a `getattr` fan-out over
//! registered hooks; the project declares both shapes, the engine follows them, and every such
//! hop is labelled `declared` with its reason, never `exact`. Invented names throughout.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{
    dispatch_receivers, CallReceiver, Config, ContractGraph, EdgeConfidence, FlowBounds,
    FlowDirection, FlowEntry,
};
use mesh_parsers::{ExtractConfig, MarkdownFormatter, PolyglotIndexer, TraceView};
use std::path::{Path, PathBuf};

const FILES: &[(&str, &str)] = &[
    (
        "/w/app/api.py",
        "from fastapi import FastAPI\n\
         from app.hooks.registry import get_registry\n\
         \n\
         app = FastAPI()\n\
         \n\
         \n\
         @app.post(\"/orders/close\")\n\
         def handle(event):\n\
         \x20   registry = get_registry()\n\
         \x20   registry.order_closed(event)\n",
    ),
    (
        "/w/app/hooks/registry.py",
        "class HookRegistry:\n\
         \x20   def __init__(self):\n\
         \x20       self.hooks = []\n\
         \n\
         \x20   def order_closed(self, e):\n\
         \x20       for h in self.hooks:\n\
         \x20           getattr(h, \"order_closed\")(e)\n\
         \n\
         \n\
         def get_registry():\n\
         \x20   return HookRegistry()\n",
    ),
    (
        "/w/app/hooks/base.py",
        "class BaseHook:\n\
         \x20   def order_closed(self, e):\n\
         \x20       pass\n",
    ),
    (
        "/w/app/hooks/mail.py",
        "from confluent_kafka import Producer\n\
         from app.hooks.base import BaseHook\n\
         \n\
         \n\
         class MailHook(BaseHook):\n\
         \x20   def __init__(self):\n\
         \x20       self._producer = Producer({\"bootstrap.servers\": \"localhost:9092\"})\n\
         \n\
         \x20   def order_closed(self, e):\n\
         \x20       self._producer.produce(\"mail.order_closed\", value=e)\n",
    ),
];

const RULES: &str = "\
[workspace]\nname = \"w\"\nroots = [\".\"]\n\
[[engines.calls.dispatch]]\n\
receiver = \"registry\"\n\
to = \"HookRegistry.{callee}\"\n\
reason = \"handlers reach the hook registry through a local\"\n\
[[engines.calls.dispatch]]\n\
caller = \"HookRegistry.*\"\n\
to = \"BaseHook+.{caller}\"\n\
reason = \"the registry runs every registered hook by name\"\n";

fn rules() -> Vec<mesh_core::DispatchRule> {
    Config::load_from_str(RULES)
        .expect("config")
        .engines
        .calls
        .expect("calls section")
        .dispatch
}

fn index(rules: &[mesh_core::DispatchRule]) -> ContractGraph {
    let cfg = ExtractConfig {
        call_receivers: dispatch_receivers(rules),
        ..ExtractConfig::default()
    };
    let mut g = ContractGraph::new();
    g.set_dispatch_rules(rules);
    for (p, text) in FILES {
        let fi = PolyglotIndexer::extract_with_config(Path::new(p), text, 0, &cfg);
        assert!(!fi.parse_failed, "{p} must parse");
        fi.apply(&mut g);
    }
    g.reconcile_edges();
    g
}

fn trace(g: &ContractGraph) -> String {
    let t = g.trace_flow(
        FlowEntry::Handler("handle"),
        FlowDirection::Forward,
        FlowBounds::default(),
        &|_| false,
    );
    MarkdownFormatter::format_flow_trace(&t, &[PathBuf::from("/w")], &Default::default(), 0, 0)
}

#[test]
fn two_declared_hops_reach_the_publish_and_say_why() {
    let g = index(&rules());
    let mut edges: Vec<(String, String, EdgeConfidence)> = g
        .call_edges()
        .iter()
        .map(|e| {
            let name = |id| g.get_node(id).map_or(String::new(), |n| n.name.to_string());
            (name(e.from), name(e.to), e.confidence)
        })
        .collect();
    edges.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    assert_eq!(
        edges,
        vec![
            (
                "HookRegistry.order_closed".to_string(),
                "MailHook.order_closed".to_string(),
                EdgeConfidence::Heuristic
            ),
            (
                "handle".to_string(),
                "HookRegistry.order_closed".to_string(),
                EdgeConfidence::Heuristic
            ),
        ]
    );
    let out = trace(&g);
    assert!(
        out.contains("[declared: handlers reach the hook registry through a local]"),
        "{out}"
    );
    assert!(
        out.contains("[declared: the registry runs every registered hook by name]"),
        "{out}"
    );
    assert!(out.contains("produce `mail.order_closed`"), "{out}");
    assert!(
        out.contains("2 hop(s) through config-declared dispatch"),
        "{out}"
    );
    // A declared hop is never `exact`, and nothing in the answer says the check is complete.
    for line in out.lines().filter(|l| l.contains("[declared:")) {
        assert!(!line.contains("exact"), "{line}");
    }
    for banned in ["xhaustive", "Do NOT", "do not grep", "verified by AST"] {
        assert!(!out.contains(banned), "{banned}: {out}");
    }
}

#[test]
fn without_the_rules_the_chain_stops_at_the_handler() {
    // The negative control: the same files, no rule, no recorded local call.
    let g = index(&[]);
    assert!(g.call_edges().is_empty());
    let out = trace(&g);
    assert!(!out.contains("declared"), "{out}");
    assert!(!out.contains("mail.order_closed"), "{out}");
}

#[test]
fn extraction_without_rules_is_the_extraction_of_before_and_a_rule_only_adds_its_local_site() {
    let (path, text) = FILES[0];
    let plain =
        PolyglotIndexer::extract_with_config(Path::new(path), text, 0, &ExtractConfig::default());
    let named = PolyglotIndexer::extract_with_config(
        Path::new(path),
        text,
        0,
        &ExtractConfig {
            call_receivers: vec!["registry".to_string()],
            ..ExtractConfig::default()
        },
    );
    assert!(plain
        .calls
        .call_sites
        .iter()
        .all(|s| !matches!(s.receiver, CallReceiver::Local(_))));
    let locals: Vec<_> = named
        .calls
        .call_sites
        .iter()
        .filter(|s| matches!(s.receiver, CallReceiver::Local(_)))
        .collect();
    assert_eq!(locals.len(), 1);
    assert_eq!(locals[0].callee, "order_closed");
    let rest: Vec<_> = named
        .calls
        .call_sites
        .iter()
        .filter(|s| !matches!(s.receiver, CallReceiver::Local(_)))
        .cloned()
        .collect();
    assert_eq!(rest, plain.calls.call_sites);
    assert_eq!(named.calls.callables, plain.calls.callables);
    assert_eq!(named.calls.imports, plain.calls.imports);
}

fn receivers_of(text: &str) -> Vec<CallReceiver> {
    let cfg = ExtractConfig {
        call_receivers: vec!["registry".to_string()],
        ..ExtractConfig::default()
    };
    PolyglotIndexer::extract_with_config(Path::new("/w/app/h.py"), text, 0, &cfg)
        .calls
        .call_sites
        .iter()
        .map(|s| s.receiver.clone())
        .collect()
}

#[test]
fn a_from_imported_object_a_rule_names_is_a_local_a_real_module_stays_a_namespace() {
    // `registry` is an object imported out of a module: the rule wins.
    assert_eq!(
        receivers_of(
            "from app.hooks import registry\n\n\ndef handle(e):\n    registry.order_closed(e)\n"
        ),
        vec![CallReceiver::Local("registry".into())]
    );
    // `import registry` binds a module: `registry.f()` is still a function of that module.
    assert_eq!(
        receivers_of("import registry\n\n\ndef handle(e):\n    registry.f(e)\n"),
        vec![CallReceiver::Namespace("registry".into())]
    );
    // The same from-import with no rule naming it keeps its namespace reading.
    let plain = PolyglotIndexer::extract_with_config(
        Path::new("/w/app/h.py"),
        "from app.hooks import registry\n\n\ndef handle(e):\n    registry.order_closed(e)\n",
        0,
        &ExtractConfig::default(),
    );
    assert_eq!(
        plain
            .calls
            .call_sites
            .iter()
            .map(|s| s.receiver.clone())
            .collect::<Vec<_>>(),
        vec![CallReceiver::Namespace("registry".into())]
    );
}

/// T96: in the places view a place reached once by a resolved call and once by a declared dispatch of
/// the same rank keeps the `declared` label (and the footer counts it), whichever comes first.
#[test]
fn a_place_reached_by_a_resolved_and_a_declared_hop_keeps_the_declared_label() {
    let g = index(&rules());
    let mut t = g.trace_flow(
        FlowEntry::Handler("handle"),
        FlowDirection::Forward,
        FlowBounds::default(),
        &|_| false,
    );
    // The same hop again, first, with its declared steps standing for resolved calls of the same rank.
    let mut resolved = t.hops[0].clone();
    for step in resolved
        .steps
        .iter_mut()
        .filter(|s| s.declared_reason().is_some())
    {
        step.via = Some(mesh_core::CompactStr::new("injected_field"));
        step.confidence = EdgeConfidence::Heuristic;
    }
    resolved.id = "0".to_string();
    t.hops.insert(0, resolved);
    let roots = [PathBuf::from("/w")];
    let text = MarkdownFormatter::format_flow_view(
        &t,
        &roots,
        &Default::default(),
        0,
        (0, 0),
        TraceView::Places,
    );
    let line = text
        .lines()
        .find(|l| l.starts_with("- `HookRegistry.order_closed`"))
        .expect("place present");
    assert!(
        line.contains("[heuristic] [declared: handlers reach the hook registry through a local]"),
        "{line}"
    );
    assert!(line.contains("hops 0, 1 (first at offset 0)"), "{line}");
    assert!(
        text.contains("2 place(s) reached through config-declared dispatch"),
        "{text}"
    );
    // Each reason is said once on its place, never merged into another place's line.
    let mail = text
        .lines()
        .find(|l| l.starts_with("- `MailHook.order_closed`"))
        .expect("place present");
    assert!(!mail.contains("handlers reach the hook registry"), "{mail}");
}

/// T96: a forced places view of a trace with an entry and no hop says so, with no impossible offset.
#[test]
fn a_places_view_of_a_trace_with_no_hop_says_so() {
    let g = index(&rules());
    let mut t = g.trace_flow(
        FlowEntry::Handler("handle"),
        FlowDirection::Forward,
        FlowBounds::default(),
        &|_| false,
    );
    t.hops.clear();
    let roots = [PathBuf::from("/w")];
    let text = MarkdownFormatter::format_flow_view(
        &t,
        &roots,
        &Default::default(),
        0,
        (0, 0),
        TraceView::Places,
    );
    assert!(text.contains("*No places: the trace has no hop"), "{text}");
    assert!(!text.contains("offset below"), "{text}");
}
