//! 9.0 T104b: a call on a freshly built instance, `Cls(..).m()` and `x = Cls(..); x.m()`, resolves
//! to `Cls.m` (Python). The direct form is as exact as the class lookup; the local form is never
//! better than `heuristic`, and a name bound twice, a module-qualified class and an unknown class
//! give no edge. Invented names throughout.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{
    CallReceiver, ContractGraph, EdgeConfidence, FlowBounds, FlowDirection, FlowEntry,
};
use mesh_parsers::{MarkdownFormatter, PolyglotIndexer};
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
    let to = |from: &str, c| (from.to_string(), "PumpDriver.start_flow".to_string(), c);
    assert_eq!(
        got,
        vec![
            to("run_inline", EdgeConfidence::Exact),
            to("run_pump", EdgeConfidence::Exact),
            to("run_pump_local", EdgeConfidence::Heuristic),
        ],
        "run_pump_rebound, run_pump_late_bound, run_pump_qualified and run_unknown must give no edge"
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
