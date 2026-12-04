//! `[[engines.calls.dispatch]]` argument form (9.0 T95): `callee` + `arg` + `to = "Class.{arg}"`.
//! The caller of a call site whose callee matches reaches the method the argument names. Names are
//! invented (`fire_event`, `Registry`, `order_paid`).

use super::calls_dispatch_tests::{build_with, edge, lines, metadata, refold, rule, sorted};
use super::calls_tests::{callable, calls, class, path, site, FileSpec};
use super::*;
use crate::config::DispatchRule;

const H: EdgeConfidence = EdgeConfidence::Heuristic;

fn arg_rule(callee: &str, arg: usize, to: &str) -> DispatchRule {
    DispatchRule {
        callee: Some(callee.to_string()),
        arg: Some(arg),
        ..rule(None, None, to, "events are fired by name")
    }
}

fn arg(site: u32, pos: u8, names: &str) -> CallArg {
    CallArg(site, pos, CompactStr::new(names))
}

fn file(path: &'static str, facts: CallFacts, consumers: Vec<(usize, &'static str)>) -> FileSpec {
    FileSpec {
        path,
        facts,
        consumers,
        producers: vec![],
    }
}

/// `pay`, `close` and `both` are entries and call a helper naming the event in argument 2;
/// the registry publishes on its methods.
fn events() -> Vec<FileSpec> {
    vec![
        file(
            "/w/app/orders.py",
            CallFacts {
                callables: vec![
                    callable(None, "pay", 3, 5),
                    callable(None, "close", 7, 9),
                    callable(None, "both", 11, 13),
                    callable(None, "audit", 15, 17),
                ],
                call_sites: vec![
                    site(0, "fire_event", CallReceiver::ArgOnly, 4),
                    site(1, "fire_event", CallReceiver::ArgOnly, 8),
                    site(2, "fire_events", CallReceiver::ArgOnly, 12),
                    // Decoys: a callee no rule matches, and a matching one whose argument
                    // names nothing.
                    site(3, "log_event", CallReceiver::ArgOnly, 16),
                    site(3, "fire_event", CallReceiver::ArgOnly, 17),
                ],
                call_args: vec![
                    arg(0, 2, "order_paid"),
                    arg(1, 2, "order_closed"),
                    arg(2, 2, "order_paid order_closed"),
                    arg(3, 2, "order_paid"),
                    arg(4, 2, ""),
                    // Another position of a matching site: not the one the rule reads.
                    arg(0, 3, "order_closed"),
                ],
                ..CallFacts::default()
            },
            vec![(3, "a"), (7, "b"), (11, "c"), (15, "d")],
        ),
        FileSpec {
            path: "/w/app/registry.py",
            facts: CallFacts {
                callables: vec![
                    callable(Some("Registry"), "order_paid", 3, 6),
                    callable(Some("Registry"), "order_closed", 8, 11),
                    callable(Some("Registry"), "order_refunded", 13, 16),
                ],
                types: vec![class("Registry", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
            consumers: vec![],
            producers: vec![
                (4, "order.paid"),
                (9, "order.closed"),
                (14, "order.refunded"),
            ],
        },
    ]
}

fn rules() -> Vec<DispatchRule> {
    vec![arg_rule("fire_event*", 2, "Registry.{arg}")]
}

#[test]
fn each_caller_reaches_the_method_its_own_argument_names() {
    let g = build_with(&rules(), &events());
    // `close` does not reach `order_paid`; `both` reaches both of its list; `audit`'s decoys give
    // nothing; position 3 of `pay` is not read; `order_refunded` is named by no argument.
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![
            edge("pay", "Registry.order_paid", H),
            edge("close", "Registry.order_closed", H),
            edge("both", "Registry.order_paid", H),
            edge("both", "Registry.order_closed", H),
        ])
    );
    assert_eq!(
        metadata(&g),
        vec![
            "declared: events are fired by name L12",
            "declared: events are fired by name L12",
            "declared: events are fired by name L4",
            "declared: events are fired by name L8",
        ]
    );
    assert_eq!(g.dispatch_rule_hits(), &[(0, 4)]);
    // The one matching site with no readable argument is counted, never an edge.
    assert_eq!(g.call_stats().dispatch_arg_unresolved, 1);
}

#[test]
fn a_prefix_and_a_suffix_around_the_argument_name_the_method() {
    let mut files = events();
    for c in &mut files[1].facts.callables {
        c.name = CompactStr::new(format!("on_{}_hook", c.name));
    }
    let g = build_with(
        &[arg_rule("fire_event*", 2, "Registry.on_{arg}_hook")],
        &files,
    );
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![
            edge("pay", "Registry.on_order_paid_hook", H),
            edge("close", "Registry.on_order_closed_hook", H),
            edge("both", "Registry.on_order_paid_hook", H),
            edge("both", "Registry.on_order_closed_hook", H),
        ])
    );
}

#[test]
fn the_table_form_over_approximates_the_same_facts() {
    // The table form links every caller matching its glob to every target: `close` reaches
    // `order_paid` and `pay` reaches `order_closed`, which the argument form rules out.
    let table = rule(None, Some("{pay,close,both}"), "Registry.order_*", "table");
    let g = build_with(&[table], &events());
    let c = sorted(calls(&g));
    assert!(
        c.contains(&edge("close", "Registry.order_paid", H)),
        "{c:?}"
    );
    assert!(
        c.contains(&edge("pay", "Registry.order_closed", H)),
        "{c:?}"
    );
}

#[test]
fn a_homonym_class_makes_the_hop_ambiguous_never_exact() {
    let mut files = events();
    files.push(FileSpec {
        path: "/w/app/other_registry.py",
        facts: CallFacts {
            callables: vec![callable(Some("Registry"), "order_paid", 3, 6)],
            types: vec![class("Registry", TypeFactKind::Class, &[])],
            ..CallFacts::default()
        },
        consumers: vec![],
        producers: vec![(4, "order.paid.v2")],
    });
    let g = build_with(&rules(), &files);
    let paid: Vec<_> = calls(&g)
        .into_iter()
        .filter(|e| e.0 == "pay" && e.1 == "Registry.order_paid")
        .collect();
    assert_eq!(paid.len(), 2);
    assert!(paid
        .iter()
        .all(|e| e.2 == EdgeConfidence::Ambiguous && e.2 != EdgeConfidence::Exact));
    // A declared hop is never `exact`, whatever the rule.
    assert!(calls(&g).iter().all(|e| e.2 != EdgeConfidence::Exact));
}

#[test]
fn a_caller_file_off_every_path_keeps_its_sites_a_plain_one_is_pruned() {
    let mut files = events();
    files.push(file(
        "/w/app/jobs.py",
        CallFacts {
            callables: vec![callable(None, "nightly", 3, 5)],
            call_sites: vec![site(0, "fire_event", CallReceiver::ArgOnly, 4)],
            call_args: vec![arg(0, 2, "order_paid")],
            ..CallFacts::default()
        },
        vec![],
    ));
    files.push(file(
        "/w/app/plain.py",
        CallFacts {
            callables: vec![callable(None, "other", 3, 5)],
            call_sites: vec![site(0, "other", CallReceiver::SameModule, 4)],
            ..CallFacts::default()
        },
        vec![],
    ));
    let g = build_with(&rules(), &files);
    let pruned = |p: &str| g.call_facts.get(&path(p)).map(|f| f.sites_pruned);
    assert_eq!(pruned("/w/app/jobs.py"), Some(false));
    assert_eq!(pruned("/w/app/plain.py"), Some(true));
    // The kept file keeps its arguments with its sites.
    let kept =
        |g: &ContractGraph, p: &str| g.call_facts.get(&path(p)).map(|f| f.facts.call_args.len());
    assert_eq!(kept(&g, "/w/app/jobs.py"), Some(1));
    // Without a rule nothing keeps the file: pruned, its stale arguments go with its sites.
    let g = build_with(&[], &files);
    assert_eq!(pruned_in(&g, "/w/app/jobs.py"), Some(true));
    assert_eq!(kept(&g, "/w/app/jobs.py"), Some(0));
}

fn pruned_in(g: &ContractGraph, p: &str) -> Option<bool> {
    g.call_facts.get(&path(p)).map(|f| f.sites_pruned)
}

#[test]
fn a_delta_reload_gives_the_layer_of_a_full_build() {
    let r = rules();
    let full = build_with(&r, &events());
    assert!(!lines(&full).is_empty());

    // `pay` now fires the closing event: its declared hop moves.
    let mut changed = events();
    changed[0].facts.call_args[0] = arg(0, 2, "order_closed");
    let mut live = build_with(&r, &events());
    live.patch_files([Path::new(changed[0].path)]);
    refold(&mut live, &changed[0]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&build_with(&r, &changed)));
    assert_ne!(lines(&live), lines(&full));

    // The registry loses `order_paid`: the targets go, the callers stay.
    let mut changed = events();
    changed[1].facts.callables.remove(0);
    let mut live = build_with(&r, &events());
    live.patch_files([Path::new(changed[1].path)]);
    refold(&mut live, &changed[1]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&build_with(&r, &changed)));

    // And back.
    let original = events();
    live.patch_files([Path::new(original[1].path)]);
    refold(&mut live, &original[1]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&full));
}

#[test]
fn a_caller_file_holding_arguments_removed_then_re_added_gives_the_full_layer() {
    let r = rules();
    let full = build_with(&r, &events());
    assert!(!lines(&full).is_empty());
    let mut live = build_with(&r, &events());
    live.patch_files([Path::new(events()[0].path)]);
    live.reconcile_delta();
    assert!(live.call_facts.get(&path(events()[0].path)).is_none());
    let mut without = events();
    without.remove(0);
    assert_eq!(lines(&live), lines(&build_with(&r, &without)));
    assert_ne!(lines(&live), lines(&full));
    refold(&mut live, &events()[0]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&full));
}

#[test]
fn rules_of_the_argument_form_are_parsed_with_reasons_for_the_invalid() {
    let ok = |r: DispatchRule| check_dispatch_rule(&r);
    assert!(ok(arg_rule("fire_*", 2, "Registry.{arg}")).is_ok());
    assert!(ok(arg_rule("fire_*", 1, "Registry.on_{arg}_hook")).is_ok());
    let bad = |r: DispatchRule| ok(r).expect_err("must be rejected");
    // `callee` excludes `receiver` and `caller`.
    let mut r = arg_rule("fire_*", 2, "Registry.{arg}");
    r.receiver = Some("registry".into());
    assert!(bad(r).contains("excludes"));
    let mut r = arg_rule("fire_*", 2, "Registry.{arg}");
    r.caller = Some("f".into());
    assert!(bad(r).contains("excludes"));
    // `callee` needs `arg` in range; `arg` only with `callee`.
    let mut r = arg_rule("fire_*", 2, "Registry.{arg}");
    r.arg = None;
    assert!(bad(r).contains("needs `arg`"));
    assert!(bad(arg_rule("fire_*", 0, "Registry.{arg}")).contains("needs `arg`"));
    assert!(bad(arg_rule("fire_*", 17, "Registry.{arg}")).contains("needs `arg`"));
    let mut r = rule(Some("registry"), None, "Registry.{callee}", "r");
    r.arg = Some(2);
    assert!(bad(r).contains("only valid with `callee`"));
    // `{arg}` required in `to` iff `arg`.
    assert!(bad(arg_rule("fire_*", 2, "Registry.order_paid")).contains("{arg}"));
    assert!(bad(arg_rule("fire_*", 2, "Registry.{arg}{arg}")).contains("{arg}"));
    assert!(bad(rule(None, Some("fire_*"), "Handlers.{arg}", "r")).contains("{arg}"));
    assert!(bad(arg_rule("fire_*", 2, "Registry")).contains("<Class>"));
    // No reason.
    let mut r = arg_rule("fire_*", 2, "Registry.{arg}");
    r.reason = " ".into();
    assert!(bad(r).contains("reason"));
    assert_eq!(
        dispatch_arg_callees(&[
            arg_rule("fire_*", 2, "A.{arg}"),
            arg_rule("fire_*", 2, "B.{arg}"),
            arg_rule("emit", 1, "A.{arg}"),
            rule(Some("registry"), None, "Registry.{callee}", "r"),
        ]),
        vec![("emit".to_string(), 1), ("fire_*".to_string(), 2)]
    );
}

#[test]
fn an_invalid_argument_rule_is_skipped_and_counted_like_the_others() {
    let mut bad = arg_rule("fire_event*", 2, "Registry.{arg}");
    bad.arg = None;
    let g = build_with(
        &[bad, arg_rule("fire_event*", 2, "Registry.{arg}")],
        &events(),
    );
    assert_eq!(g.call_stats().dispatch_ignored, 1);
    assert_eq!(g.dispatch_rule_hits(), &[(1, 4)]);
}

#[test]
fn argument_text_becomes_method_names_or_nothing() {
    let names = |t: &str| arg_method_names(t);
    assert_eq!(names("Events.ORDER_PAID").as_deref(), Some("order_paid"));
    assert_eq!(
        names("  pkg.Events.OrderPaid ").as_deref(),
        Some("orderpaid")
    );
    assert_eq!(
        names("[Events.ORDER_PAID, Events.ORDER_CLOSED]").as_deref(),
        Some("order_paid order_closed")
    );
    assert_eq!(names("(Events.A,\n   Events.B,)").as_deref(), Some("a b"));
    assert_eq!(names("[Events.A, Events.A]").as_deref(), Some("a"));
    assert_eq!(names("(Events.A)").as_deref(), Some("a"));
    // Not dotted identifiers: a string, a call, a bare variable, a number, an expression, a
    // list with one such element, an empty list, a long text.
    for t in [
        "\"order.paid\"",
        "'order_paid'",
        "make(Events.A)",
        "event",
        "1.5",
        "Events.A + Events.B",
        "[Events.A, make()]",
        "[]",
        "",
        "Events.",
        "[Events.A,, Events.B]",
        &format!("Events.{}", "x".repeat(300)),
    ] {
        assert_eq!(names(t), None, "{t}");
    }
}

#[test]
fn an_argument_fact_round_trips_and_an_empty_list_leaves_the_json_unchanged() {
    let plain = CallFacts {
        callables: vec![callable(None, "f", 1, 3)],
        call_sites: vec![site(0, "m", CallReceiver::SameModule, 2)],
        ..CallFacts::default()
    };
    let json = serde_json::to_string(&plain).expect("serialize");
    assert!(!json.contains("call_args"), "{json}");
    let with = CallFacts {
        call_sites: vec![site(0, "m", CallReceiver::ArgOnly, 2)],
        call_args: vec![arg(0, 2, "order_paid")],
        ..plain
    };
    let json = serde_json::to_string(&with).expect("serialize");
    assert!(
        json.contains("\"call_args\":[[0,2,\"order_paid\"]]"),
        "{json}"
    );
    assert!(json.contains("[0,\"m\",7,\"\",2]"), "{json}");
    let back: CallFacts = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(back, with);
    // Merging shifts the site index of the appended file.
    let mut merged = with.clone();
    merged.merge(with);
    assert_eq!(merged.call_args[1], arg(1, 2, "order_paid"));
}
