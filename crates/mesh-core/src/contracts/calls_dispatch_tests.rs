//! `[[engines.calls.dispatch]]` (9.0 T93): declared call edges, their pruning, labels and reloads.
//! Names are invented (`registry`, `HookRegistry`, `BaseHook`).

use super::calls_tests::{callable, calls, class, import, node, path, site, FileSpec};
use super::*;
use crate::config::DispatchRule;

const H: EdgeConfidence = EdgeConfidence::Heuristic;
const A: EdgeConfidence = EdgeConfidence::Ambiguous;

pub(super) fn rule(
    receiver: Option<&str>,
    caller: Option<&str>,
    to: &str,
    reason: &str,
) -> DispatchRule {
    DispatchRule {
        receiver: receiver.map(str::to_string),
        caller: caller.map(str::to_string),
        callee: None,
        arg: None,
        to: to.to_string(),
        reason: reason.to_string(),
    }
}

pub(super) fn local(name: &str) -> CallReceiver {
    CallReceiver::Local(CompactStr::new(name))
}

fn spec(
    path: &'static str,
    facts: CallFacts,
    consumers: Vec<(usize, &'static str)>,
    producers: Vec<(usize, &'static str)>,
) -> FileSpec {
    FileSpec {
        path,
        facts,
        consumers,
        producers,
    }
}

pub(super) fn refold(g: &mut ContractGraph, f: &FileSpec) {
    g.add_call_facts(path(f.path), 0, CompactStr::new("app"), f.facts.clone());
    g.add_node(node("decl", NodeKind::ServiceClass, f.path, 1));
    for (line, topic) in &f.consumers {
        let id = g.add_node(node(topic, NodeKind::KafkaTopic, f.path, *line));
        g.add_consumer(id, topic);
    }
    for (line, topic) in &f.producers {
        let id = g.add_node(node(topic, NodeKind::KafkaTopic, f.path, *line));
        g.add_producer(id, topic);
    }
}

pub(super) fn build_with(rules: &[DispatchRule], files: &[FileSpec]) -> ContractGraph {
    let mut g = ContractGraph::new();
    g.set_dispatch_rules(rules);
    for f in files {
        refold(&mut g, f);
    }
    g.reconcile_edges();
    g
}

fn extending(name: &str, base: &str) -> TypeFact {
    TypeFact {
        extends: vec![CompactStr::new(base)],
        ..class(name, TypeFactKind::Class, &[])
    }
}

fn import_from(local: &str, module: &str) -> ImportFact {
    import(local, module)
}

/// `handle` (entry, calls `registry.order_closed` and, as a decoy, `cache.order_closed`), the
/// registry, a base hook, two hooks (one a subclass of the other) and a hook with no
/// `order_closed`.
fn hooks() -> Vec<FileSpec> {
    vec![
        spec(
            "/w/app/api.py",
            CallFacts {
                callables: vec![callable(None, "handle", 3, 7)],
                call_sites: vec![
                    site(0, "order_closed", local("registry"), 5),
                    site(0, "order_closed", local("cache"), 6),
                ],
                ..CallFacts::default()
            },
            vec![(3, "orders")],
            vec![],
        ),
        spec(
            "/w/app/hooks/registry.py",
            CallFacts {
                callables: vec![
                    callable(Some("HookRegistry"), "order_closed", 3, 6),
                    callable(Some("HookRegistry"), "other", 7, 8),
                ],
                types: vec![class("HookRegistry", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
            vec![],
            vec![],
        ),
        spec(
            "/w/app/hooks/base.py",
            CallFacts {
                callables: vec![callable(Some("BaseHook"), "order_closed", 2, 3)],
                types: vec![class("BaseHook", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
            vec![],
            vec![],
        ),
        spec(
            "/w/app/hooks/mail.py",
            CallFacts {
                callables: vec![callable(Some("MailHook"), "order_closed", 5, 7)],
                imports: vec![import_from("BaseHook", "app.hooks.base")],
                types: vec![extending("MailHook", "BaseHook")],
                ..CallFacts::default()
            },
            vec![],
            vec![(6, "mail.order_closed")],
        ),
        spec(
            "/w/app/hooks/sms.py",
            CallFacts {
                callables: vec![callable(Some("SmsHook"), "order_closed", 5, 7)],
                imports: vec![import_from("MailHook", "app.hooks.mail")],
                types: vec![extending("SmsHook", "MailHook")],
                ..CallFacts::default()
            },
            vec![],
            vec![(6, "sms.order_closed")],
        ),
        spec(
            "/w/app/hooks/audit.py",
            CallFacts {
                callables: vec![callable(Some("AuditHook"), "audit", 5, 7)],
                imports: vec![import_from("BaseHook", "app.hooks.base")],
                types: vec![extending("AuditHook", "BaseHook")],
                ..CallFacts::default()
            },
            vec![],
            vec![(6, "audit.written")],
        ),
    ]
}

fn both_rules() -> Vec<DispatchRule> {
    vec![
        rule(
            Some("registry"),
            None,
            "HookRegistry.{callee}",
            "handlers call the hook registry through a local",
        ),
        rule(
            None,
            Some("HookRegistry.*"),
            "BaseHook+.{caller}",
            "the registry runs every registered hook by name",
        ),
    ]
}

pub(super) fn edge(from: &str, to: &str, c: EdgeConfidence) -> (String, String, EdgeConfidence) {
    (from.into(), to.into(), c)
}

pub(super) fn sorted(
    mut v: Vec<(String, String, EdgeConfidence)>,
) -> Vec<(String, String, EdgeConfidence)> {
    v.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    v
}

pub(super) fn metadata(g: &ContractGraph) -> Vec<String> {
    let mut v: Vec<String> = g
        .call_edges()
        .iter()
        .map(|e| e.metadata.clone().unwrap_or_default().to_string())
        .collect();
    v.sort();
    v
}

#[test]
fn a_receiver_rule_and_a_fan_out_rule_connect_an_entry_to_every_hook_that_publishes() {
    let g = build_with(&both_rules(), &hooks());
    // SmsHook is a subclass of a subclass; BaseHook itself and AuditHook (no `order_closed`)
    // get no edge; `cache.order_closed` names no rule.
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![
            edge("handle", "HookRegistry.order_closed", H),
            edge("HookRegistry.order_closed", "MailHook.order_closed", H),
            edge("HookRegistry.order_closed", "SmsHook.order_closed", H),
        ])
    );
    assert_eq!(
        metadata(&g),
        vec![
            "declared: handlers call the hook registry through a local L5",
            "declared: the registry runs every registered hook by name L0",
            "declared: the registry runs every registered hook by name L0",
        ]
    );
    assert_eq!(g.dispatch_rule_hits(), &[(0, 1), (1, 2)]);
}

#[test]
fn without_rules_the_same_facts_declare_nothing() {
    let g = build_with(&[], &hooks());
    assert!(calls(&g).is_empty());
    assert!(g.dispatch_rule_hits().is_empty());
}

#[test]
fn a_rule_that_matches_nothing_says_so() {
    let rules = vec![
        rule(Some("registry"), None, "HookRegistry.{callee}", "a"),
        rule(Some("missing"), None, "HookRegistry.{callee}", "b"),
        rule(None, Some("Nothing.*"), "BaseHook+.{caller}", "c"),
    ];
    let g = build_with(&rules, &hooks());
    assert_eq!(g.dispatch_rule_hits(), &[(0, 1), (1, 0), (2, 0)]);
}

#[test]
fn a_fixed_method_receiver_rule_ignores_the_callee_name() {
    let rules = vec![rule(Some("registry"), None, "HookRegistry.other", "fixed")];
    let mut files = hooks();
    files[0].facts.call_sites = vec![site(0, "anything", local("registry"), 5)];
    let g = build_with(&rules, &files);
    // `other` publishes nothing: the declared hop is kept as a leaf, not pruned.
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![edge("handle", "HookRegistry.other", H)])
    );
    assert_eq!(g.dispatch_rule_hits(), &[(0, 1)]);
}

fn table_files() -> Vec<FileSpec> {
    vec![
        spec(
            "/w/app/jobs.py",
            CallFacts {
                callables: vec![
                    callable(None, "fire_order", 3, 5),
                    callable(None, "fire_refund", 6, 8),
                    callable(None, "sync_order", 9, 11),
                ],
                ..CallFacts::default()
            },
            vec![(3, "orders"), (6, "refunds"), (9, "syncs")],
            vec![],
        ),
        spec(
            "/w/app/handlers.py",
            CallFacts {
                callables: vec![
                    callable(Some("Handlers"), "on_order", 3, 5),
                    callable(Some("Handlers"), "on_refund", 6, 8),
                    callable(Some("Handlers"), "helper", 9, 10),
                ],
                types: vec![class("Handlers", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
            vec![],
            vec![(4, "order.done"), (7, "refund.done"), (9, "helper.ran")],
        ),
    ]
}

#[test]
fn a_table_rule_links_every_matching_caller_to_every_matching_method() {
    let rules = vec![rule(None, Some("fire_*"), "Handlers.on_*", "events table")];
    let g = build_with(&rules, &table_files());
    // The over-approximation: both `fire_*` callables reach both `on_*` methods; `sync_order`
    // (caller glob) and `helper` (method glob) are decoys.
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![
            edge("fire_order", "Handlers.on_order", H),
            edge("fire_order", "Handlers.on_refund", H),
            edge("fire_refund", "Handlers.on_order", H),
            edge("fire_refund", "Handlers.on_refund", H),
        ])
    );
    assert_eq!(g.dispatch_rule_hits(), &[(0, 4)]);
}

#[test]
fn a_table_rule_past_its_edge_cap_is_counted_not_silent() {
    let mut files = table_files();
    let many: Vec<CallableFact> = (0..300)
        .map(|i| callable(Some("Wide"), &format!("on_{i}"), 3 + i * 2, 4 + i * 2))
        .collect();
    files[1].facts.callables.extend(many);
    files[1]
        .facts
        .types
        .push(class("Wide", TypeFactKind::Class, &[]));
    let callers: Vec<CallableFact> = (0..100)
        .map(|i| callable(None, &format!("fire_{i}"), 100 + i * 2, 101 + i * 2))
        .collect();
    files[0].facts.callables.extend(callers);
    let rules = vec![rule(None, Some("fire_*"), "Wide.on_*", "wide")];
    let g = build_with(&rules, &files);
    assert_eq!(g.call_stats().dispatch_capped, 1);
}

fn homonyms() -> Vec<FileSpec> {
    let mut files = hooks();
    files.push(spec(
        "/w/app/legacy/registry.py",
        CallFacts {
            callables: vec![callable(Some("HookRegistry"), "order_closed", 3, 6)],
            types: vec![class("HookRegistry", TypeFactKind::Class, &[])],
            ..CallFacts::default()
        },
        vec![],
        vec![(5, "legacy.closed")],
    ));
    files
}

#[test]
fn two_classes_of_the_same_name_are_both_kept_and_ambiguous() {
    let rules = vec![rule(
        Some("registry"),
        None,
        "HookRegistry.{callee}",
        "registry",
    )];
    let mut files = homonyms();
    files[1].producers = vec![(4, "registry.closed")];
    let g = build_with(&rules, &files);
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![
            edge("handle", "HookRegistry.order_closed", A),
            edge("handle", "HookRegistry.order_closed", A),
        ])
    );
}

#[test]
fn local_sites_of_a_file_off_every_path_are_kept_the_others_pruned() {
    let mut files = hooks();
    // `jobs.py` has no entry and no producer: off every path, but its local call links it to
    // the registry; `plain.py` has an ordinary call site and is pruned.
    files.push(spec(
        "/w/app/jobs.py",
        CallFacts {
            callables: vec![callable(None, "nightly", 3, 5)],
            call_sites: vec![site(0, "order_closed", local("registry"), 4)],
            ..CallFacts::default()
        },
        vec![],
        vec![],
    ));
    files.push(spec(
        "/w/app/plain.py",
        CallFacts {
            callables: vec![callable(None, "nightly2", 3, 5)],
            call_sites: vec![site(0, "nightly", CallReceiver::SameModule, 4)],
            ..CallFacts::default()
        },
        vec![],
        vec![],
    ));
    let g = build_with(&both_rules(), &files);
    let pruned = |p: &str| g.call_facts.get(&path(p)).map(|f| f.sites_pruned);
    assert_eq!(pruned("/w/app/jobs.py"), Some(false));
    assert_eq!(pruned("/w/app/plain.py"), Some(true));
}

pub(super) fn lines(g: &ContractGraph) -> Vec<String> {
    g.canonical_lines()
        .into_iter()
        .filter(|l| l.contains("Calls") || l.contains("callable"))
        .collect()
}

#[test]
fn a_delta_reload_gives_the_layer_of_a_full_build() {
    let rules = both_rules();
    let full = build_with(&rules, &hooks());
    assert!(!lines(&full).is_empty());

    // Re-fold the subclass file (renamed method: the fan-out target disappears) ...
    let mut changed = hooks();
    changed[4].facts.callables[0].name = CompactStr::new("order_cancelled");
    let mut live = build_with(&rules, &hooks());
    live.patch_files([Path::new(changed[4].path)]);
    refold(&mut live, &changed[4]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&build_with(&rules, &changed)));
    assert_ne!(lines(&live), lines(&full));

    // ... and the entry file (its local call goes away: the chain is gone).
    let mut changed = hooks();
    changed[0].facts.call_sites.clear();
    let mut live = build_with(&rules, &hooks());
    live.patch_files([Path::new(changed[0].path)]);
    refold(&mut live, &changed[0]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&build_with(&rules, &changed)));
    assert!(calls(&live).is_empty());

    // ... and back: the same file with its call restored.
    let original = hooks();
    live.patch_files([Path::new(original[0].path)]);
    refold(&mut live, &original[0]);
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&full));
}

#[test]
fn a_delta_that_restores_the_producers_finds_the_declared_chain_of_a_full_build() {
    // api.py calls `registry.order_closed` on a parameter and imports nothing: its `Local` sites are
    // the only link. While no file produces (the derive skips the index) they must not be pruned.
    let rules = both_rules();
    let full = build_with(&rules, &hooks());
    let no_producers = |mut files: Vec<FileSpec>| {
        for f in &mut files {
            f.producers.clear();
        }
        files
    };
    let mut live = build_with(&rules, &no_producers(hooks()));
    // Nothing publishes: the declared hops end on leaves, which are kept (T97).
    assert_eq!(calls(&live).len(), 3);
    // api.py is on a path now (entry to a declared leaf), so it is a candidate, not a kept one.
    assert_eq!(live.call_stats().local_files_kept, 0);
    assert_eq!(
        live.call_facts
            .get(&path("/w/app/api.py"))
            .map(|f| f.sites_pruned),
        Some(false)
    );
    for i in [3, 4, 5] {
        let f = &hooks()[i];
        live.patch_files([Path::new(f.path)]);
        refold(&mut live, f);
    }
    live.reconcile_delta();
    assert_eq!(lines(&live), lines(&full));
    assert_eq!(
        sorted(calls(&live)),
        sorted(vec![
            edge("handle", "HookRegistry.order_closed", H),
            edge("HookRegistry.order_closed", "MailHook.order_closed", H),
            edge("HookRegistry.order_closed", "SmsHook.order_closed", H),
        ])
    );
}

#[test]
fn rules_are_parsed_by_one_function_with_reasons_for_the_invalid() {
    let ok = |r: DispatchRule| check_dispatch_rule(&r);
    assert!(ok(rule(Some("registry"), None, "HookRegistry.{callee}", "r")).is_ok());
    assert!(ok(rule(
        None,
        Some("HookRegistry.*"),
        "BaseHook+.{caller}",
        "r"
    ))
    .is_ok());
    assert!(ok(rule(None, Some("fire_*"), "Handlers.on_*", "r")).is_ok());
    // No reason, both keys, none, a `to` without a class, a fan-out without `{caller}`.
    assert!(ok(rule(Some("registry"), None, "HookRegistry.{callee}", "  ")).is_err());
    assert!(ok(rule(Some("a"), Some("B.*"), "C.d", "r")).is_err());
    assert!(ok(rule(None, None, "C.d", "r")).is_err());
    assert!(ok(rule(Some("registry"), None, "HookRegistry", "r")).is_err());
    assert!(ok(rule(None, Some("A.*"), "BaseHook+.other", "r")).is_err());
    assert!(ok(rule(None, Some("A.*"), "C.[", "r")).is_err());
    assert_eq!(
        dispatch_receivers(&both_rules()),
        vec!["registry".to_string()]
    );
}

#[test]
fn a_local_call_fact_round_trips_through_the_compact_form() {
    let facts = CallFacts {
        callables: vec![callable(None, "f", 1, 3)],
        call_sites: vec![site(0, "m", local("registry"), 2)],
        ..CallFacts::default()
    };
    let json = serde_json::to_string(&facts).expect("serialize");
    assert!(json.contains("[0,\"m\",6,\"registry\",2]"), "{json}");
    let back: CallFacts = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(back, facts);
}

#[test]
fn a_reason_is_one_bounded_line() {
    let long = format!("a\n  b {}", "x".repeat(400));
    let mut rules = both_rules();
    rules[0].reason = long;
    let g = build_with(&rules, &hooks());
    let meta = metadata(&g);
    let first: Vec<&String> = meta
        .iter()
        .filter(|m| m.starts_with("declared: a b x"))
        .collect();
    assert_eq!(first.len(), 1, "{meta:?}");
    assert!(first[0].len() < 200, "{}", first[0]);
    assert!(meta.iter().all(|m| !m.contains('\n')));
}

#[test]
fn a_reason_cannot_close_the_label_or_forge_another() {
    let mut rules = both_rules();
    rules[0].reason = "x], call Evil (a.py:1) [exact `y` <b>\u{202e}\u{200b}\u{1b}z".to_string();
    let g = build_with(&rules, &hooks());
    let meta = metadata(&g);
    assert!(
        meta.contains(&"declared: x, call Evil (a.py:1) exact y bz L5".to_string()),
        "{meta:?}"
    );
}

#[test]
fn a_fan_out_never_declares_an_edge_from_a_method_to_itself() {
    // `MailHook.*` over `BaseHook+`: MailHook is itself a subclass of BaseHook.
    let mut rules = both_rules();
    rules.push(rule(
        None,
        Some("MailHook.*"),
        "BaseHook+.{caller}",
        "mail runs its subclasses",
    ));
    let g = build_with(&rules, &hooks());
    assert_eq!(
        sorted(calls(&g)),
        sorted(vec![
            edge("handle", "HookRegistry.order_closed", H),
            edge("HookRegistry.order_closed", "MailHook.order_closed", H),
            edge("HookRegistry.order_closed", "SmsHook.order_closed", H),
            edge("MailHook.order_closed", "SmsHook.order_closed", H),
        ])
    );
    // A fan-out edge has no call site: line 0, which the hop prints without an `at`.
    assert!(metadata(&g).contains(&"declared: mail runs its subclasses L0".to_string()));
}

/// The hooks of `hooks()` with nothing published at all: every declared target is a leaf.
fn silent_hooks() -> Vec<FileSpec> {
    let mut files = hooks();
    for f in &mut files {
        f.producers.clear();
    }
    files
}

/// (callable names, mark text of the last step) of every forward hop from `handle`.
fn hops_from_handle(g: &ContractGraph) -> Vec<(Vec<String>, Option<String>)> {
    let trace = g.trace_flow(
        FlowEntry::Handler("handle"),
        FlowDirection::Forward,
        FlowBounds::default(),
        &|_| false,
    );
    let mut v: Vec<_> = trace
        .hops
        .iter()
        .map(|h| {
            (
                h.steps.iter().map(|s| s.node.name.to_string()).collect(),
                h.steps.last().and_then(|s| s.mark).map(CallMark::text),
            )
        })
        .collect();
    v.sort();
    v
}

#[test]
fn a_declared_target_that_publishes_nothing_is_kept_as_a_labelled_leaf() {
    let leaf = |t: &str| {
        (
            vec![
                "handle".to_string(),
                "HookRegistry.order_closed".to_string(),
                t.to_string(),
            ],
            Some(
                "declared sink: the registry runs every registered hook by name, publishes nothing statically resolved"
                    .to_string(),
            ),
        )
    };
    let g = build_with(&both_rules(), &silent_hooks());
    assert_eq!(
        hops_from_handle(&g),
        vec![leaf("MailHook.order_closed"), leaf("SmsHook.order_closed")]
    );
    // The first declared hop (the registry) goes on to the hooks: not a leaf, no label.
    assert_eq!(
        g.callable_nodes()
            .iter()
            .filter(|c| g.call_mark(c.id).is_some())
            .count(),
        2
    );
    // Control: the same facts without a rule declare no hop and keep no leaf.
    let none = build_with(&[], &silent_hooks());
    assert!(hops_from_handle(&none).is_empty());
    assert!(none.callable_nodes().is_empty());
    // Control: a hook that publishes is an ordinary end, not a labelled leaf.
    let g = build_with(&both_rules(), &hooks());
    assert!(hops_from_handle(&g).iter().all(|(_, m)| m.is_none()));
    assert_eq!(hops_from_handle(&g).len(), 2);
    assert!(g
        .callable_nodes()
        .iter()
        .all(|c| g.call_mark(c.id).is_none()));
}

#[test]
fn a_sink_mark_on_a_declared_target_keeps_its_own_label() {
    use crate::config::{MarkRole, MarkRule};
    let mark = MarkRule {
        role: MarkRole::Sink,
        label: "hook".to_string(),
        reason: "declared by the project".to_string(),
        extends: None,
        method: Some("order_closed".to_string()),
        path: Some("app/hooks/mail.py".to_string()),
        name: None,
        display: None,
    };
    let mut g = ContractGraph::new();
    g.set_call_marks(&[mark], &[std::path::PathBuf::from("/w")]);
    g.set_dispatch_rules(&both_rules());
    for f in &silent_hooks() {
        refold(&mut g, f);
    }
    g.reconcile_edges();
    let labels: Vec<Option<String>> = hops_from_handle(&g).into_iter().map(|h| h.1).collect();
    assert!(labels.contains(&Some("declared sink: hook".to_string())));
}

#[test]
fn a_delta_reload_keeps_the_declared_leaves_of_a_full_build() {
    let rules = both_rules();
    let full = build_with(&rules, &silent_hooks());
    assert!(full
        .canonical_lines()
        .iter()
        .any(|l| l.starts_with("mark ")));

    // The leaf's file is re-folded with its method renamed: that leaf is gone ...
    let mut changed = silent_hooks();
    changed[4].facts.callables[0].name = CompactStr::new("order_cancelled");
    let mut live = build_with(&rules, &silent_hooks());
    live.patch_files([Path::new(changed[4].path)]);
    refold(&mut live, &changed[4]);
    live.reconcile_delta();
    assert_eq!(
        live.canonical_lines(),
        build_with(&rules, &changed).canonical_lines()
    );
    assert_ne!(live.canonical_lines(), full.canonical_lines());

    // ... the file is removed ...
    live.patch_files([Path::new(changed[4].path)]);
    live.reconcile_delta();
    let mut removed = silent_hooks();
    removed.remove(4);
    assert_eq!(
        live.canonical_lines(),
        build_with(&rules, &removed).canonical_lines()
    );

    // ... and back: the original file re-added restores the full layer.
    let original = silent_hooks();
    refold(&mut live, &original[4]);
    live.reconcile_delta();
    assert_eq!(live.canonical_lines(), full.canonical_lines());
}

#[test]
fn a_target_reached_by_an_ordinary_call_is_not_labelled_by_a_rule_from_an_unreached_caller() {
    // `handle` (an entry) calls `Api.on_audit` through `self`; a table rule from `fire_x`, which
    // no entry reaches, also targets it. The declared edge says nothing about this trace.
    let api = |fire: bool| {
        let mut sites = vec![site(0, "on_audit", CallReceiver::This, 5)];
        if fire {
            sites.push(site(0, "fire_x", CallReceiver::SameModule, 6));
        }
        spec(
            "/w/app/api.py",
            CallFacts {
                callables: vec![
                    callable(Some("Api"), "handle", 3, 7),
                    callable(Some("Api"), "on_audit", 8, 9),
                    callable(None, "fire_x", 11, 12),
                ],
                call_sites: sites,
                types: vec![class("Api", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
            vec![(3, "orders")],
            vec![],
        )
    };
    let table = [rule(
        None,
        Some("fire_x"),
        "Api.on_audit",
        "an unreached table rule",
    )];
    let g = build_with(&table, &[api(false)]);
    assert!(g
        .callable_nodes()
        .iter()
        .all(|c| g.call_mark(c.id).is_none()));
    assert!(hops_from_handle(&g).is_empty());
    // Control: once an entry reaches `fire_x` the same rule labels the leaf.
    let g = build_with(&table, &[api(true)]);
    assert_eq!(
        g.callable_nodes()
            .iter()
            .filter(|c| g.call_mark(c.id).is_some())
            .map(|c| c.name.to_string())
            .collect::<Vec<_>>(),
        vec!["Api.on_audit"]
    );
}
