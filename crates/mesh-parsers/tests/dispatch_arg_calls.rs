//! 9.0 T95: `[[engines.calls.dispatch]]` argument form on hand-written Python and TypeScript. A
//! helper `fire_event(registry, Events.ORDER_PAID, o)` picks the target from an argument at each
//! call site; the rule `callee` + `arg` links each caller to the method ITS argument names, where
//! the table form links every caller of the helper to every method. Invented names throughout.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{
    dispatch_arg_callees, CallReceiver, Config, ContractGraph, FlowBounds, FlowDirection, FlowEntry,
};
use mesh_parsers::{ExtractConfig, MarkdownFormatter, PolyglotIndexer};
use std::path::{Path, PathBuf};

const PY: &[(&str, &str)] = &[
    (
        "/w/app/bus.py",
        "TABLE = {\"order_paid\": \"order_paid\", \"order_closed\": \"order_closed\"}\n\
         \n\
         \n\
         def fire_event(registry, name, obj):\n\
         \x20   getattr(registry, TABLE[name])(obj)\n\
         \n\
         \n\
         def fire_events(registry, names, obj):\n\
         \x20   for n in names:\n\
         \x20       getattr(registry, TABLE[n])(obj)\n",
    ),
    (
        "/w/app/registry.py",
        "from confluent_kafka import Producer\n\
         \n\
         \n\
         class Registry:\n\
         \x20   def __init__(self):\n\
         \x20       self._producer = Producer({\"bootstrap.servers\": \"localhost:9092\"})\n\
         \n\
         \x20   def order_paid(self, o):\n\
         \x20       self._producer.produce(\"order.paid\", value=o)\n\
         \n\
         \x20   def order_closed(self, o):\n\
         \x20       self._producer.produce(\"order.closed\", value=o)\n",
    ),
    (
        "/w/app/api.py",
        "from fastapi import FastAPI\n\
         from app.bus import fire_event, fire_events\n\
         from app.state import Events, registry\n\
         \n\
         app = FastAPI()\n\
         \n\
         \n\
         @app.post(\"/pay\")\n\
         def pay_order(o):\n\
         \x20   fire_event(registry, Events.ORDER_PAID, o)\n\
         \n\
         \n\
         @app.post(\"/close\")\n\
         def close_order(o):\n\
         \x20   fire_event(registry, Events.ORDER_CLOSED, o)\n\
         \n\
         \n\
         @app.post(\"/both\")\n\
         def pay_and_close(o):\n\
         \x20   fire_events(registry, [Events.ORDER_PAID, Events.ORDER_CLOSED], o)\n\
         \n\
         \n\
         @app.post(\"/dynamic\")\n\
         def by_name(o, name):\n\
         \x20   fire_event(registry, name, o)\n\
         \x20   fire_event(registry, \"order_paid\", o)\n\
         \x20   fire_event(registry, event=Events.ORDER_PAID, obj=o)\n",
    ),
];

const TS: &[(&str, &str)] = &[
    (
        "/w/src/bus.ts",
        "export function fireEvent(registry: unknown, name: unknown, obj: unknown) {}\n\
         export function fireEvents(registry: unknown, names: unknown, obj: unknown) {}\n",
    ),
    (
        "/w/src/registry.ts",
        "import { Kafka } from 'kafkajs';\n\
         const producer = new Kafka({ brokers: [] }).producer();\n\
         export class Registry {\n\
         \x20 async order_paid(o: unknown) {\n\
         \x20   await producer.send({ topic: 'order.paid', messages: [] });\n\
         \x20 }\n\
         \x20 async order_closed(o: unknown) {\n\
         \x20   await producer.send({ topic: 'order.closed', messages: [] });\n\
         \x20 }\n\
         }\n",
    ),
    (
        "/w/src/orders.controller.ts",
        "import { Controller, Post } from '@nestjs/common';\n\
         import { fireEvent, fireEvents } from './bus';\n\
         \n\
         @Controller('orders')\n\
         export class OrdersController {\n\
         \x20 @Post('pay')\n\
         \x20 payOrder(o: unknown) {\n\
         \x20   fireEvent(registry, Events.ORDER_PAID, o);\n\
         \x20 }\n\
         \x20 @Post('close')\n\
         \x20 closeOrder(o: unknown) {\n\
         \x20   fireEvent(registry, Events.ORDER_CLOSED, o);\n\
         \x20 }\n\
         \x20 @Post('both')\n\
         \x20 payAndClose(o: unknown) {\n\
         \x20   fireEvents(registry, [Events.ORDER_PAID, Events.ORDER_CLOSED], o);\n\
         \x20 }\n\
         \x20 @Post('spread')\n\
         \x20 spread(o: unknown, rest: unknown[]) {\n\
         \x20   fireEvent(...rest, Events.ORDER_PAID, o);\n\
         \x20 }\n\
         }\n",
    ),
];

fn config(rules: &str) -> Vec<mesh_core::DispatchRule> {
    Config::load_from_str(&format!(
        "[workspace]\nname = \"w\"\nroots = [\".\"]\n{rules}"
    ))
    .expect("config")
    .engines
    .calls
    .map(|c| c.dispatch)
    .unwrap_or_default()
}

fn arg_rule(callee: &str, to: &str) -> String {
    format!(
        "[[engines.calls.dispatch]]\ncallee = \"{callee}\"\narg = 2\nto = \"{to}\"\n\
         reason = \"events are fired by name\"\n"
    )
}

fn extract_config(rules: &[mesh_core::DispatchRule]) -> ExtractConfig {
    ExtractConfig {
        call_arg_callees: dispatch_arg_callees(rules),
        ..ExtractConfig::default()
    }
}

fn index(files: &[(&str, &str)], rules: &[mesh_core::DispatchRule]) -> ContractGraph {
    let cfg = extract_config(rules);
    let mut g = ContractGraph::new();
    g.set_dispatch_rules(rules);
    for (p, text) in files {
        let fi = PolyglotIndexer::extract_with_config(Path::new(p), text, 0, &cfg);
        assert!(!fi.parse_failed, "{p} must parse");
        fi.apply(&mut g);
    }
    g.reconcile_edges();
    g
}

/// The handlers of the steps of the reverse trace of `topic`, from the rendered answer.
fn reverse(g: &ContractGraph, topic: &str) -> String {
    let t = g.trace_flow(
        FlowEntry::Topic(topic),
        FlowDirection::Reverse,
        FlowBounds::default(),
        &|_| false,
    );
    MarkdownFormatter::format_flow_trace(&t, &[PathBuf::from("/w")], &Default::default(), 0, 0)
}

fn reaches(out: &str, handlers: &[&str]) -> Vec<bool> {
    handlers.iter().map(|h| out.contains(h)).collect()
}

#[test]
fn python_reverse_trace_follows_the_argument_the_table_form_follows_every_caller() {
    let handlers = ["pay_order", "close_order", "pay_and_close", "by_name"];
    let rule = config(&arg_rule("fire_event*", "Registry.{arg}"));
    let g = index(PY, &rule);
    let paid = reverse(&g, "order.paid");
    assert_eq!(
        reaches(&paid, &handlers),
        [true, false, true, false],
        "{paid}"
    );
    assert!(
        paid.contains("[declared: events are fired by name]"),
        "{paid}"
    );
    let closed = reverse(&g, "order.closed");
    assert_eq!(
        reaches(&closed, &handlers),
        [false, true, true, false],
        "{closed}"
    );
    for line in paid.lines().filter(|l| l.contains("[declared:")) {
        assert!(!line.contains("exact"), "{line}");
    }
    // The three calls of `by_name` name no target (a variable, a string literal, a keyword
    // argument): they fold into one unreadable site of that callable, counted and never an edge.
    assert_eq!(g.call_stats().dispatch_arg_unresolved, 1);

    // The table form on the same files: every caller of the helper reaches every event.
    let table = config(
        "[[engines.calls.dispatch]]\ncaller = \"fire_event*\"\nto = \"Registry.order_*\"\n\
         reason = \"table\"\n",
    );
    let g = index(PY, &table);
    let paid = reverse(&g, "order.paid");
    assert_eq!(reaches(&paid, &handlers[..3]), [true, true, true], "{paid}");
}

#[test]
fn typescript_reverse_trace_follows_the_argument_the_table_form_follows_every_caller() {
    let handlers = ["payOrder", "closeOrder", "payAndClose", "spread"];
    let rule = config(&arg_rule("fireEvent*", "Registry.{arg}"));
    let g = index(TS, &rule);
    let paid = reverse(&g, "order.paid");
    assert_eq!(
        reaches(&paid, &handlers),
        [true, false, true, false],
        "{paid}"
    );
    assert!(
        paid.contains("[declared: events are fired by name]"),
        "{paid}"
    );
    let closed = reverse(&g, "order.closed");
    assert_eq!(
        reaches(&closed, &handlers),
        [false, true, true, false],
        "{closed}"
    );
    // A spread before the position makes the position unreliable: counted, no edge.
    assert_eq!(g.call_stats().dispatch_arg_unresolved, 1);

    let table = config(
        "[[engines.calls.dispatch]]\ncaller = \"fireEvent*\"\nto = \"Registry.order_*\"\n\
         reason = \"table\"\n",
    );
    let g = index(TS, &table);
    let paid = reverse(&g, "order.paid");
    assert_eq!(reaches(&paid, &handlers[..3]), [true, true, true], "{paid}");
}

#[test]
fn without_a_rule_extraction_is_the_extraction_of_before() {
    // The negative control: the same files with no rule, and with a rule no callee matches, carry
    // no argument and no argument-only site; a rule only adds its own sites and arguments.
    for (path, text) in PY.iter().chain(TS) {
        let plain = PolyglotIndexer::extract_with_config(
            Path::new(path),
            text,
            0,
            &ExtractConfig::default(),
        );
        let other = PolyglotIndexer::extract_with_config(
            Path::new(path),
            text,
            0,
            &extract_config(&config(&arg_rule("nothing_*", "Registry.{arg}"))),
        );
        assert_eq!(plain.calls, other.calls, "{path}");
        assert!(plain.calls.call_args.is_empty(), "{path}");
        assert!(plain
            .calls
            .call_sites
            .iter()
            .all(|s| s.receiver != CallReceiver::ArgOnly));
        let json = serde_json::to_string(&plain.calls).expect("serialize");
        assert!(!json.contains("call_args"), "{path}: {json}");

        let named = PolyglotIndexer::extract_with_config(
            Path::new(path),
            text,
            0,
            &extract_config(&config(&arg_rule("fire*", "Registry.{arg}"))),
        );
        let rest: Vec<_> = named
            .calls
            .call_sites
            .iter()
            .filter(|s| s.receiver != CallReceiver::ArgOnly)
            .cloned()
            .collect();
        // Sites that also carry an argument stay where they were; only the unresolved callees
        // (a helper no import or module function names) are new.
        assert!(rest.len() <= plain.calls.call_sites.len() + named.calls.call_args.len());
        assert_eq!(named.calls.callables, plain.calls.callables, "{path}");
    }
}

#[test]
fn only_the_derived_method_names_are_kept_never_the_argument_text() {
    let secret = ["sk", "live", "abcdef"].concat();
    let text = format!(
        "def f(o):\n    fire_event(registry, \"{secret}\", o)\n    fire_event(registry, Events.ORDER_PAID, o)\n"
    );
    let named = PolyglotIndexer::extract_with_config(
        Path::new("/w/app/h.py"),
        &text,
        0,
        &extract_config(&config(&arg_rule("fire_event", "Registry.{arg}"))),
    );
    let json = serde_json::to_string(&named.calls).expect("serialize");
    assert!(!json.contains(&secret), "{json}");
    assert!(
        json.contains("\"call_args\":[[0,2,\"\"],[1,2,\"order_paid\"]]"),
        "{json}"
    );
}

#[test]
fn two_calls_of_one_helper_in_one_callable_are_two_sites() {
    let text =
        "def f(o):\n    fire_event(registry, Events.A, o)\n    fire_event(registry, Events.B, o)\n";
    let named = PolyglotIndexer::extract_with_config(
        Path::new("/w/app/h.py"),
        text,
        0,
        &extract_config(&config(&arg_rule("fire_event", "Registry.{arg}"))),
    );
    let names: Vec<&str> = named.calls.call_args.iter().map(|a| a.2.as_str()).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(named.calls.call_sites.len(), 2);
}
