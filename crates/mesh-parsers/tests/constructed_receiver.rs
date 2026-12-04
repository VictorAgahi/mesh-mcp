//! 9.0 T104b: a call on a freshly built instance, `Cls(..).m()` and `x = Cls(..); x.m()`, resolves
//! to `Cls.m` (Python). The direct form is as exact as the class lookup; the local form is never
//! better than `heuristic`, and a name bound twice, a module-qualified class and an unknown class
//! give no edge. Invented names throughout.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{
    CallReceiver, ContractGraph, EdgeConfidence, FlowBounds, FlowDirection, FlowEntry,
};
use mesh_parsers::{ExtractConfig, MarkdownFormatter, PolyglotIndexer};
use std::path::{Path, PathBuf};

const FILES: &[(&str, &str)] = &[
    (
        "/w/orchard/jobs.py",
        "from celery import shared_task\n\
         from orchard import pump\n\
         from orchard.pump import PumpDriver\n\
         \n\
         \n\
         @shared_task\n\
         def run_pump():\n\
         \x20   PumpDriver().start_flow(3)\n\
         \n\
         \n\
         @shared_task\n\
         def run_pump_local():\n\
         \x20   d = PumpDriver()\n\
         \x20   d.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_pump_rebound():\n\
         \x20   d = PumpDriver()\n\
         \x20   d = None\n\
         \x20   d.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_pump_late_bound():\n\
         \x20   d = None\n\
         \x20   d = PumpDriver()\n\
         \x20   d.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_pump_qualified():\n\
         \x20   pump.PumpDriver().start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_param_shadow(PumpDriver):\n\
         \x20   d = PumpDriver()\n\
         \x20   d.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_param_shadow_direct(PumpDriver):\n\
         \x20   PumpDriver().start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_comprehension(others):\n\
         \x20   d = PumpDriver()\n\
         \x20   return [d.start_flow() for d in others]\n\
         \n\
         \n\
         @shared_task\n\
         def run_rebound_after():\n\
         \x20   d = PumpDriver()\n\
         \x20   d.start_flow()\n\
         \x20   d = None\n\
         \n\
         \n\
         @shared_task\n\
         def run_nested_import():\n\
         \x20   d = PumpDriver()\n\
         \x20   d.start_flow()\n\
         \x20   from orchard.other import d\n\
         \n\
         \n\
         @shared_task\n\
         def run_match(x):\n\
         \x20   d = PumpDriver()\n\
         \x20   match x:\n\
         \x20       case [d]:\n\
         \x20           pass\n\
         \x20   d.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_nested_def():\n\
         \x20   d = PumpDriver()\n\
         \x20   def d():\n\
         \x20       pass\n\
         \x20   d.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_before():\n\
         \x20   e.start_flow()\n\
         \x20   e = PumpDriver()\n\
         \n\
         \n\
         @shared_task\n\
         def pumped():\n\
         \x20   pumped = PumpDriver()\n\
         \x20   pumped.start_flow()\n\
         \n\
         \n\
         @shared_task\n\
         def run_unknown():\n\
         \x20   MissingDriver().start_flow()\n",
    ),
    (
        "/w/orchard/pump.py",
        "from celery import shared_task\n\
         \n\
         \n\
         @shared_task\n\
         def flow_started():\n\
         \x20   pass\n\
         \n\
         \n\
         class PumpDriver:\n\
         \x20   def start_flow(self, n=1):\n\
         \x20       flow_started.delay()\n\
         \n\
         \n\
         @shared_task\n\
         def run_inline():\n\
         \x20   PumpDriver().start_flow()\n",
    ),
    (
        "/w/orchard/notify.py",
        "from abc import ABC\n\
         from celery import shared_task\n\
         \n\
         \n\
         @shared_task\n\
         def sms_sent():\n\
         \x20   pass\n\
         \n\
         \n\
         class Notifier(ABC):\n\
         \x20   def send(self):\n\
         \x20       sms_sent.delay()\n\
         \n\
         \x20   def ping(self):\n\
         \x20       sms_sent.delay()\n\
         \n\
         \n\
         class SmsNotifier(Notifier):\n\
         \x20   def send(self):\n\
         \x20       sms_sent.delay()\n\
         \n\
         \n\
         class PushNotifier(Notifier):\n\
         \x20   def send(self):\n\
         \x20       sms_sent.delay()\n\
         \n\
         \n\
         @shared_task\n\
         def run_notify():\n\
         \x20   Notifier().send()\n\
         \n\
         \n\
         @shared_task\n\
         def run_inherited():\n\
         \x20   SmsNotifier().ping()\n",
    ),
];

fn index() -> ContractGraph {
    let mut g = ContractGraph::new();
    for (p, text) in FILES {
        let fi = PolyglotIndexer::extract(Path::new(p), text, 0);
        assert!(!fi.parse_failed, "{p} must parse");
        fi.apply(&mut g);
    }
    g.reconcile_edges();
    g
}

fn edges(g: &ContractGraph) -> Vec<(String, String, EdgeConfidence)> {
    let mut v: Vec<_> = g
        .call_edges()
        .iter()
        .map(|e| {
            let name = |id| g.get_node(id).map_or(String::new(), |n| n.name.to_string());
            (name(e.from), name(e.to), e.confidence)
        })
        .collect();
    v.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    v
}

fn trace(g: &ContractGraph, task: &str) -> String {
    let t = g.trace_flow(
        FlowEntry::Handler(task),
        FlowDirection::Forward,
        FlowBounds::default(),
        &|_| false,
    );
    MarkdownFormatter::format_flow_trace(&t, &[PathBuf::from("/w")], &Default::default(), 0, 0)
}

#[test]
fn only_the_direct_and_the_once_bound_forms_resolve() {
    let got = edges(&index());
    let to = |from: &str, m: &str, c| (from.to_string(), m.to_string(), c);
    let flow = "PumpDriver.start_flow";
    assert_eq!(
        got,
        vec![
            // A local named like its own callable is still one binding.
            to("pumped", flow, EdgeConfidence::Heuristic),
            to("run_inherited", "Notifier.ping", EdgeConfidence::Exact),
            to("run_inline", flow, EdgeConfidence::Exact),
            // `Notifier()` builds the abstract class itself: not `SmsNotifier.send`, not both.
            to("run_notify", "Notifier.send", EdgeConfidence::Exact),
            to("run_pump", flow, EdgeConfidence::Exact),
            to("run_pump_local", flow, EdgeConfidence::Heuristic),
        ],
        "every other task of jobs.py is a decoy and must give no edge"
    );
}

#[test]
fn a_task_reaches_the_publish_through_a_constructed_instance() {
    let g = index();
    let out = trace(&g, "run_pump");
    let call = out.find("call `PumpDriver.start_flow`").expect(&out);
    let produce = out.find("produce `flow_started`").expect(&out);
    assert!(call < produce, "{out}");
    assert!(out.contains("at F1:8 [constructed, exact]"), "{out}");
    let local = trace(&g, "run_pump_local");
    assert!(local.contains("produce `flow_started`"), "{local}");
    assert!(
        local.contains("at F1:14 [constructed, heuristic]"),
        "{local}"
    );
    for no_edge in [
        "run_pump_rebound",
        "run_pump_late_bound",
        "run_pump_qualified",
        "run_param_shadow",
        "run_param_shadow_direct",
        "run_comprehension",
        "run_rebound_after",
        "run_nested_import",
        "run_match",
        "run_nested_def",
        "run_before",
        "run_unknown",
    ] {
        let out = trace(&g, no_edge);
        assert!(!out.contains("produce `flow_started`"), "{no_edge}: {out}");
    }
}

#[test]
fn the_facts_name_the_class_and_survive_the_cache_round_trip() {
    let fi = PolyglotIndexer::extract(Path::new(FILES[0].0), FILES[0].1, 0);
    let mut sites: Vec<_> = fi
        .calls
        .call_sites
        .iter()
        .filter(|s| s.callee == "start_flow")
        .map(|s| s.receiver.clone())
        .filter(|r| {
            matches!(
                r,
                CallReceiver::Constructed(_) | CallReceiver::ConstructedLocal(_)
            )
        })
        .collect();
    sites.dedup();
    assert_eq!(
        sites,
        vec![
            CallReceiver::Constructed("PumpDriver".into()),
            CallReceiver::ConstructedLocal("PumpDriver".into()),
        ]
    );
    // The import of the class stays: nothing else in the file names it.
    assert!(fi.calls.imports.iter().any(|i| i.local == "PumpDriver"));
    let json = serde_json::to_string(&fi.calls).expect("serialize");
    let back: mesh_core::CallFacts = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(back, fi.calls);
}

fn receivers_of(code: &str) -> Vec<CallReceiver> {
    let fi = PolyglotIndexer::extract(Path::new("/w/orchard/x.py"), code, 0);
    assert!(!fi.parse_failed, "must parse");
    fi.calls
        .call_sites
        .iter()
        .map(|s| s.receiver.clone())
        .filter(|r| {
            matches!(
                r,
                CallReceiver::Constructed(_) | CallReceiver::ConstructedLocal(_)
            )
        })
        .collect()
}

#[test]
fn only_a_capitalised_non_stdlib_class_is_constructed() {
    // Positive control: an imported class and a class of the file.
    assert_eq!(
        receivers_of("from orchard.pump import PumpDriver\n\n\ndef f():\n    PumpDriver().go()\n"),
        vec![CallReceiver::Constructed("PumpDriver".into())]
    );
    assert_eq!(
        receivers_of(
            "class Local:\n    def go(self):\n        pass\n\n\ndef f():\n    Local().go()\n"
        ),
        vec![CallReceiver::Constructed("Local".into())]
    );
    // A standard-library class names no workspace class.
    assert_eq!(
        receivers_of(
            "from collections import OrderedDict\n\n\ndef f():\n    OrderedDict().popitem()\n"
        ),
        vec![]
    );
    // A lowercase name is a factory function, not a class.
    assert_eq!(
        receivers_of(
            "from orchard.pump import make_driver\n\n\ndef f():\n    make_driver().go()\n"
        ),
        vec![]
    );
    assert_eq!(
        receivers_of(
            "class driver:\n    def go(self):\n        pass\n\n\ndef f():\n    driver().go()\n"
        ),
        vec![]
    );
    // A parameter named like the class shadows it, in both forms.
    assert_eq!(
        receivers_of(
            "from orchard.pump import PumpDriver\n\n\ndef f(PumpDriver):\n    PumpDriver().go()\n"
        ),
        vec![]
    );
}

/// A rebound local that carries a declared argument read keeps the read (as an `ArgOnly` site, what
/// it was before `ConstructedLocal` existed); a sibling variable bound once keeps its class.
#[test]
fn a_rebound_local_keeps_its_declared_argument_and_a_sibling_keeps_its_class() {
    let code = "from orchard.bus import Bus, Events, fire\n\n\ndef run():\n    d = Bus()\n    d.fire(1, Events.A)\n    x = Bus()\n    x.fire(2, Events.B)\n    fire(3, Events.C)\n    d = Bus()\n";
    let cfg = ExtractConfig {
        call_arg_callees: vec![("fire".to_string(), 2)],
        ..ExtractConfig::default()
    };
    let fi = PolyglotIndexer::extract_with_config(Path::new("/w/orchard/x.py"), code, 0, &cfg);
    assert!(!fi.parse_failed, "must parse");
    let read: Vec<(CallReceiver, String, String)> = fi
        .calls
        .call_sites
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let arg = fi
                .calls
                .call_args
                .iter()
                .find(|a| a.0 as usize == i)
                .map(|a| a.2.to_string())
                .unwrap_or_default();
            (s.receiver.clone(), s.callee.to_string(), arg)
        })
        .collect();
    assert_eq!(
        read,
        vec![
            (CallReceiver::ArgOnly, "fire".to_string(), "a".to_string()),
            (
                CallReceiver::ConstructedLocal("Bus".into()),
                "fire".to_string(),
                "b".to_string()
            ),
            (
                CallReceiver::ImportedSymbol,
                "fire".to_string(),
                "c".to_string()
            ),
        ]
    );
}
