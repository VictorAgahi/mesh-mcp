//! `[[engines.calls.mark]]` (9.0 T94): declared entry and sink callables, selectors, labels,
//! reloads and caps. Names are invented (`BaseAction`, `CloseOrder`, `Step`).

use super::calls_tests::{callable, class, import, inject, node, path, site, FileSpec};
use super::*;
use crate::config::{DispatchRule, MarkRole, MarkRule};

fn mark(role: MarkRole, label: &str) -> MarkRule {
    MarkRule {
        role,
        label: label.to_string(),
        reason: "declared by the project".to_string(),
        extends: None,
        method: None,
        path: None,
        name: None,
        display: None,
    }
}

fn spec(path: &'static str, facts: CallFacts) -> FileSpec {
    FileSpec {
        path,
        facts,
        consumers: vec![],
        producers: vec![],
    }
}

fn extending(name: &str, base: &str) -> TypeFact {
    TypeFact {
        extends: vec![CompactStr::new(base)],
        ..class(name, TypeFactKind::Class, &[])
    }
}

fn refold(g: &mut ContractGraph, f: &FileSpec) {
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

fn build_with(marks: &[MarkRule], dispatch: &[DispatchRule], files: &[FileSpec]) -> ContractGraph {
    build_rooted(marks, dispatch, files, "/w")
}

fn build_rooted(
    marks: &[MarkRule],
    dispatch: &[DispatchRule],
    files: &[FileSpec],
    root: &str,
) -> ContractGraph {
    let mut g = ContractGraph::new();
    let roots: Vec<std::path::PathBuf> = if root.is_empty() {
        Vec::new()
    } else {
        vec![std::path::PathBuf::from(root)]
    };
    g.set_call_marks(marks, &roots);
    g.set_dispatch_rules(dispatch);
    for f in files {
        refold(&mut g, f);
    }
    g.reconcile_edges();
    g
}

/// `CloseOrder.run` (a `BaseAction`) and `Unrelated.run` call `close_order`, which publishes;
/// `CloseOrder.helper` is not `run`; `ArchiveOrder.run` reaches nothing.
fn actions() -> Vec<FileSpec> {
    vec![
        FileSpec {
            path: "/w/app/service.py",
            facts: CallFacts {
                callables: vec![callable(None, "close_order", 3, 6)],
                ..CallFacts::default()
            },
            consumers: vec![],
            producers: vec![(5, "order.closed")],
        },
        spec(
            "/w/app/actions/base.py",
            CallFacts {
                callables: vec![callable(Some("BaseAction"), "run", 2, 3)],
                types: vec![class("BaseAction", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
        ),
        spec(
            "/w/app/actions/close.py",
            CallFacts {
                callables: vec![
                    callable(Some("CloseOrder"), "run", 5, 7),
                    callable(Some("CloseOrder"), "helper", 8, 9),
                    callable(Some("ArchiveOrder"), "run", 12, 13),
                    callable(Some("Unrelated"), "run", 16, 17),
                ],
                call_sites: vec![
                    site(0, "close_order", CallReceiver::ImportedSymbol, 6),
                    site(1, "close_order", CallReceiver::ImportedSymbol, 9),
                    site(3, "close_order", CallReceiver::ImportedSymbol, 17),
                ],
                imports: vec![
                    import("BaseAction", "app.actions.base"),
                    import("close_order", "app.service"),
                ],
                types: vec![
                    extending("CloseOrder", "BaseAction"),
                    extending("ArchiveOrder", "BaseAction"),
                    class("Unrelated", TypeFactKind::Class, &[]),
                ],
                ..CallFacts::default()
            },
        ),
    ]
}

fn names(g: &ContractGraph) -> Vec<String> {
    g.callable_nodes()
        .iter()
        .map(|n| n.name.to_string())
        .collect()
}

fn calls(g: &ContractGraph) -> Vec<(String, String)> {
    let name = |id| g.get_node(id).map_or(String::new(), |n| n.name.to_string());
    g.call_edges()
        .iter()
        .map(|e| (name(e.from), name(e.to)))
        .collect()
}

fn entry_rule() -> MarkRule {
    MarkRule {
        extends: Some("BaseAction".into()),
        method: Some("run".into()),
        display: Some("{owner}".into()),
        ..mark(MarkRole::Entry, "action")
    }
}

#[test]
fn a_declared_entry_keeps_its_chain_under_its_display_name() {
    let g = build_with(&[entry_rule()], &[], &actions());
    // `CloseOrder.run` is a `BaseAction.run`; `helper` (not `run`), `ArchiveOrder.run` (no path)
    // and `Unrelated.run` (not a `BaseAction`) are not entries.
    assert_eq!(names(&g), vec!["CloseOrder", "close_order"]);
    assert_eq!(calls(&g), vec![("CloseOrder".into(), "close_order".into())]);
    let entry = g.callable_nodes().iter().find(|n| n.name == "CloseOrder");
    let mark = entry.and_then(|n| g.call_mark(n.id)).expect("marked");
    assert_eq!(mark.text(), "declared entry: action");
    assert_eq!(g.call_mark_hits(), &[(0, 2)]);
}

#[test]
fn without_a_rule_the_same_facts_keep_no_chain() {
    let g = build_with(&[], &[], &actions());
    assert!(names(&g).is_empty());
    assert!(g.call_mark_hits().is_empty());
}

#[test]
fn every_selector_must_match_and_each_has_its_decoy() {
    let rules = vec![
        MarkRule {
            extends: Some("BaseAction".into()),
            ..mark(MarkRole::Entry, "a")
        },
        MarkRule {
            extends: Some("BaseAction".into()),
            method: Some("run".into()),
            ..mark(MarkRole::Entry, "b")
        },
        MarkRule {
            method: Some("run".into()),
            ..mark(MarkRole::Entry, "c")
        },
        MarkRule {
            path: Some("app/actions/close.py".into()),
            ..mark(MarkRole::Entry, "d")
        },
        MarkRule {
            path: Some("app/service.py, app/actions/base.py".into()),
            ..mark(MarkRole::Entry, "e")
        },
        MarkRule {
            path: Some("app/{service,actions/base}.py".into()),
            ..mark(MarkRole::Entry, "f")
        },
        MarkRule {
            path: Some("elsewhere/**".into()),
            ..mark(MarkRole::Entry, "g")
        },
        MarkRule {
            name: Some("Unrelated.run".into()),
            ..mark(MarkRole::Entry, "h")
        },
        MarkRule {
            name: Some("run".into()),
            ..mark(MarkRole::Entry, "i")
        },
        MarkRule {
            name: Some("close_*".into()),
            ..mark(MarkRole::Entry, "j")
        },
        MarkRule {
            method: Some("close_order".into()),
            ..mark(MarkRole::Entry, "k")
        },
        MarkRule {
            extends: Some("Missing".into()),
            ..mark(MarkRole::Entry, "l")
        },
        MarkRule {
            extends: Some("BaseAction".into()),
            path: Some("app/actions/base.py".into()),
            ..mark(MarkRole::Entry, "m")
        },
    ];
    let g = build_with(&rules, &[], &actions());
    let counts: Vec<usize> = g.call_mark_hits().iter().map(|h| h.1).collect();
    // a: the three subclass methods, never `BaseAction.run` itself; b: the two `run`s of them;
    // c: any `run` (four with the base's); d: the four callables of the file; e / f: a comma
    // list and a brace list name the service and the base file (one callable each); g: no file;
    // h: a glob with a dot reads `Owner.name`; i: the bare name; j: free functions only;
    // k: `method` needs an owner; l: an unknown base; m: the subclass selector and the path
    // together leave none (the subclasses are in another file).
    assert_eq!(counts, vec![3, 2, 4, 4, 2, 2, 0, 1, 4, 1, 0, 0, 0]);
}

/// `Worker.process` consumes `order.close_requested` and calls a step and an audit log through
/// injected fields; neither publishes.
fn steps() -> Vec<FileSpec> {
    vec![
        FileSpec {
            path: "/w/app/worker.py",
            facts: CallFacts {
                callables: vec![callable(Some("Worker"), "process", 3, 8)],
                call_sites: vec![
                    site(0, "execute", CallReceiver::InjectedField("step".into()), 5),
                    site(0, "execute", CallReceiver::InjectedField("audit".into()), 6),
                ],
                imports: vec![
                    import("Step", "app.sinks.step"),
                    import("Audit", "app.other.audit"),
                ],
                injections: vec![
                    inject("Worker", "step", "Step"),
                    inject("Worker", "audit", "Audit"),
                ],
                types: vec![class("Worker", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
            consumers: vec![(3, "order.close_requested")],
            producers: vec![],
        },
        spec(
            "/w/app/sinks/step.py",
            CallFacts {
                callables: vec![callable(Some("Step"), "execute", 2, 4)],
                types: vec![class("Step", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
        ),
        spec(
            "/w/app/other/audit.py",
            CallFacts {
                callables: vec![callable(Some("Audit"), "execute", 2, 4)],
                types: vec![class("Audit", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
        ),
    ]
}

#[test]
fn a_declared_sink_is_kept_like_a_producer_and_its_decoy_is_not() {
    let sink = MarkRule {
        path: Some("sinks/**".into()),
        method: Some("execute".into()),
        ..mark(MarkRole::Sink, "step")
    };
    let g = build_with(&[sink], &[], &steps());
    assert_eq!(names(&g), vec!["Step.execute", "Worker.process"]);
    assert_eq!(
        calls(&g),
        vec![("Worker.process".into(), "Step.execute".into())]
    );
    let step = g.callable_nodes().iter().find(|n| n.name == "Step.execute");
    let mark = step.and_then(|n| g.call_mark(n.id)).expect("marked");
    assert_eq!(mark.text(), "declared sink: step");
    // Without the rule the worker reaches no publish: nothing is kept.
    assert!(names(&build_with(&[], &[], &steps())).is_empty());
}

fn hooks() -> Vec<FileSpec> {
    let local = |n: &str| CallReceiver::Local(CompactStr::new(n));
    vec![
        spec(
            "/w/app/api.py",
            CallFacts {
                callables: vec![callable(None, "handle", 3, 7)],
                call_sites: vec![site(0, "order_closed", local("registry"), 5)],
                ..CallFacts::default()
            },
        ),
        spec(
            "/w/app/hooks/registry.py",
            CallFacts {
                callables: vec![callable(Some("HookRegistry"), "order_closed", 3, 6)],
                types: vec![class("HookRegistry", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
        ),
        spec(
            "/w/app/hooks/base.py",
            CallFacts {
                callables: vec![callable(Some("BaseHook"), "order_closed", 2, 3)],
                types: vec![class("BaseHook", TypeFactKind::Class, &[])],
                ..CallFacts::default()
            },
        ),
        spec(
            "/w/app/hooks/mail.py",
            CallFacts {
                callables: vec![callable(Some("MailHook"), "order_closed", 5, 7)],
                imports: vec![import("BaseHook", "app.hooks.base")],
                types: vec![extending("MailHook", "BaseHook")],
                ..CallFacts::default()
            },
        ),
    ]
}

fn hook_dispatch() -> Vec<DispatchRule> {
    let rule = |receiver: Option<&str>, caller: Option<&str>, to: &str| DispatchRule {
        receiver: receiver.map(str::to_string),
        caller: caller.map(str::to_string),
        callee: None,
        arg: None,
        to: to.to_string(),
        reason: "hooks run by name".to_string(),
    };
    vec![
        rule(Some("registry"), None, "HookRegistry.{callee}"),
        rule(None, Some("HookRegistry.*"), "BaseHook+.{caller}"),
    ]
}

fn hook_marks() -> Vec<MarkRule> {
    vec![
        MarkRule {
            name: Some("handle".into()),
            ..mark(MarkRole::Entry, "action")
        },
        MarkRule {
            extends: Some("BaseHook".into()),
            ..mark(MarkRole::Sink, "hook")
        },
    ]
}

#[test]
fn an_entry_to_declared_dispatch_to_sink_path_is_kept_and_labelled() {
    // No consumer, no producer anywhere: the path exists only through the three declarations.
    let g = build_with(&hook_marks(), &hook_dispatch(), &hooks());
    assert_eq!(
        names(&g),
        vec![
            "handle",
            "MailHook.order_closed",
            "HookRegistry.order_closed"
        ]
    );
    let label = |n: &str| {
        g.callable_nodes()
            .iter()
            .find(|c| c.name == n)
            .and_then(|c| g.call_mark(c.id))
            .map(CallMark::text)
    };
    assert_eq!(label("handle").as_deref(), Some("declared entry: action"));
    assert_eq!(label("HookRegistry.order_closed"), None);
    assert_eq!(
        label("MailHook.order_closed").as_deref(),
        Some("declared sink: hook")
    );
    let trace = g.trace_flow(
        FlowEntry::Handler("handle"),
        FlowDirection::Forward,
        FlowBounds::default(),
        &|_| false,
    );
    assert_eq!(trace.hops.len(), 1);
    let steps: Vec<(String, Option<String>)> = trace.hops[0]
        .steps
        .iter()
        .map(|s| (s.node.name.to_string(), s.mark.map(CallMark::text)))
        .collect();
    assert_eq!(
        steps,
        vec![
            ("handle".into(), Some("declared entry: action".into())),
            ("HookRegistry.order_closed".into(), None),
            (
                "MailHook.order_closed".into(),
                Some("declared sink: hook".into())
            ),
        ]
    );
}

#[test]
fn a_reverse_trace_from_a_publish_lists_the_declared_entry() {
    let mut files = actions();
    files[0].producers = vec![(5, "order.closed")];
    let g = build_with(&[entry_rule()], &[], &files);
    let trace = g.trace_flow(
        FlowEntry::Topic("order.closed"),
        FlowDirection::Reverse,
        FlowBounds::default(),
        &|_| false,
    );
    assert_eq!(trace.hops.len(), 1);
    let last = trace.hops[0].steps.last().expect("steps");
    assert_eq!(last.node.name, "CloseOrder");
    assert_eq!(
        last.mark.map(CallMark::text).as_deref(),
        Some("declared entry: action")
    );
    assert_eq!(trace.hops[0].end, Some(FlowEnd::Origin));
}

#[test]
fn a_delta_reload_gives_the_layer_of_a_full_build() {
    let (marks, dispatch) = (hook_marks(), hook_dispatch());
    let full = build_with(&marks, &dispatch, &hooks());
    assert!(full
        .canonical_lines()
        .iter()
        .any(|l| l.starts_with("mark ")));

    // The sink's file is re-folded with its method renamed: the declared chain is gone ...
    let mut changed = hooks();
    changed[3].facts.callables[0].name = CompactStr::new("order_cancelled");
    let mut live = build_with(&marks, &dispatch, &hooks());
    live.patch_files([Path::new(changed[3].path)]);
    refold(&mut live, &changed[3]);
    live.reconcile_delta();
    let fresh = build_with(&marks, &dispatch, &changed);
    assert_eq!(live.canonical_lines(), fresh.canonical_lines());
    assert_ne!(live.canonical_lines(), full.canonical_lines());
    assert_eq!(live.call_mark_hits(), fresh.call_mark_hits());

    // ... and back.
    let original = hooks();
    live.patch_files([Path::new(original[3].path)]);
    refold(&mut live, &original[3]);
    live.reconcile_delta();
    assert_eq!(live.canonical_lines(), full.canonical_lines());

    // The entry's file re-folded in place changes nothing.
    live.patch_files([Path::new(original[0].path)]);
    refold(&mut live, &original[0]);
    live.reconcile_delta();
    assert_eq!(live.canonical_lines(), full.canonical_lines());
}

#[test]
fn rules_are_parsed_by_one_function_with_reasons_for_the_invalid() {
    let ok = |r: MarkRule| check_mark_rule(&r);
    let base = || MarkRule {
        method: Some("run".into()),
        ..mark(MarkRole::Entry, "x")
    };
    assert!(ok(base()).is_ok());
    assert!(ok(MarkRule {
        path: Some("jobs/{a,b}/**,*.py".into()),
        display: Some("{owner}.{method}".into()),
        ..base()
    })
    .is_ok());
    // No selector, blank label, blank reason, nested braces, unclosed brace, empty alternative,
    // a bad glob, a bad base name, an unknown display.
    assert!(ok(mark(MarkRole::Sink, "x")).is_err());
    assert!(ok(MarkRule {
        label: " ".into(),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        reason: "\n".into(),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        path: Some("a/{b,{c,d}}".into()),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        path: Some("a/{b".into()),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        path: Some("a/*.py,".into()),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        method: Some("[".into()),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        extends: Some("a.b".into()),
        ..base()
    })
    .is_err());
    assert!(ok(MarkRule {
        display: Some("{class}".into()),
        ..base()
    })
    .is_err());
}

#[test]
fn a_label_cannot_close_the_bracket_or_forge_another_mark() {
    let rule = MarkRule {
        label: "x] [declared sink: forged `y` <b>\u{202e}\u{1b}".to_string(),
        ..entry_rule()
    };
    let g = build_with(&[rule], &[], &actions());
    let entry = g.callable_nodes().iter().find(|n| n.name == "CloseOrder");
    let text = entry
        .and_then(|n| g.call_mark(n.id))
        .map(CallMark::text)
        .expect("marked");
    assert_eq!(text, "declared entry: x declared sink: forged y b");
}

#[test]
fn ignored_and_capped_rules_are_counted_not_silent() {
    let bad = mark(MarkRole::Sink, "none");
    let g = build_with(&[bad, entry_rule()], &[], &actions());
    assert_eq!(g.call_stats().mark_ignored, 1);
    // The valid rule keeps its configured position for `doctor`.
    assert_eq!(g.call_mark_hits(), &[(1, 2)]);

    // One rule selecting more callables than the cap keeps the cap and says so.
    let many = MAX_MARKED_PER_RULE + 5;
    let callables: Vec<CallableFact> = (0..many as u32)
        .map(|i| callable(Some("Big"), &format!("m{i}"), i * 2 + 1, i * 2 + 2))
        .collect();
    let files = vec![FileSpec {
        path: "/w/app/big.py",
        facts: CallFacts {
            callables,
            ..CallFacts::default()
        },
        consumers: vec![],
        producers: vec![(1, "t")],
    }];
    let rule = MarkRule {
        method: Some("m*".into()),
        ..mark(MarkRole::Entry, "big")
    };
    let g = build_with(&[rule], &[], &files);
    assert_eq!(g.call_stats().mark_capped, 1);
    assert_eq!(g.call_mark_hits(), &[(0, MAX_MARKED_PER_RULE)]);
}

/// `Worker.process` calls `Step.execute`, which sits at `<root>/<step_rel>` (a `.py` path under
/// `app/`); the worker consumes a topic, so a sink at the step is the only thing kept.
fn worker_and_step(root: &str, step_rel: &str) -> Vec<FileSpec> {
    let leak = |s: String| -> &'static str { Box::leak(s.into_boxed_str()) };
    let module = step_rel.trim_end_matches(".py").replace('/', ".");
    let mut files = steps();
    files.truncate(2);
    files[0].path = leak(format!("{root}/app/worker.py"));
    files[0].facts.imports = vec![import("Step", leak(module))];
    files[0].facts.call_sites.truncate(1);
    files[0].facts.injections = vec![inject("Worker", "step", "Step")];
    files[1].path = leak(format!("{root}/{step_rel}"));
    files
}

fn step_sink(path: &str) -> MarkRule {
    MarkRule {
        path: Some(path.into()),
        method: Some("execute".into()),
        ..mark(MarkRole::Sink, "step")
    }
}

/// A `path` selector reads the path relative to its root: a directory above the root that is
/// named like the pattern marks nothing, so the answer does not depend on the checkout.
#[test]
fn a_path_selector_reads_the_root_relative_path() {
    let root = "/home/u/src/proj";
    let files = worker_and_step(root, "app/sinks/step.py");
    let marked =
        |glob: &str, root: &str| names(&build_rooted(&[step_sink(glob)], &[], &files, root)).len();
    // `src/` is above the root: not part of the file's path in the workspace.
    assert_eq!(marked("src/**", root), 0);
    assert_eq!(marked("proj/**", root), 0);
    assert_eq!(marked("sinks/**", root), 2);
    assert_eq!(marked("app/sinks/*.py", root), 2);
    // Without a root holding the file the whole path is what is known.
    assert_eq!(marked("src/**", ""), 2);
}

/// `*` stays within one directory; `**` crosses them.
#[test]
fn a_star_in_a_path_selector_does_not_cross_directories() {
    let nested = worker_and_step("/w", "app/sinks/a/step.py");
    let flat = worker_and_step("/w", "app/sinks/step.py");
    let marked =
        |glob: &str, files: &[FileSpec]| names(&build_with(&[step_sink(glob)], &[], files)).len();
    assert_eq!(marked("sinks/*.py", &flat), 2);
    assert_eq!(marked("sinks/*.py", &nested), 0);
    assert_eq!(marked("sinks/**", &nested), 2);
    assert_eq!(marked("sinks/**/*.py", &nested), 2);
}

/// A base defined outside the workspace (a framework class) has no type to resolve to: the
/// text of the heritage seeds, then the subclasses of those are followed.
#[test]
fn extends_seeds_from_the_heritage_text_of_an_undefined_base() {
    let files = vec![
        spec(
            "/w/app/cmd.py",
            CallFacts {
                callables: vec![
                    callable(Some("Cmd"), "handle", 2, 3),
                    callable(Some("SubCmd"), "handle", 6, 7),
                    callable(Some("Other"), "handle", 10, 11),
                ],
                call_sites: vec![
                    site(0, "close_order", CallReceiver::ImportedSymbol, 3),
                    site(1, "close_order", CallReceiver::ImportedSymbol, 7),
                    site(2, "close_order", CallReceiver::ImportedSymbol, 11),
                ],
                imports: vec![import("close_order", "app.service")],
                types: vec![
                    extending("Cmd", "django.BaseCommand"),
                    extending("SubCmd", "Cmd"),
                    extending("Other", "BaseCommandX"),
                ],
                ..CallFacts::default()
            },
        ),
        FileSpec {
            path: "/w/app/service.py",
            facts: CallFacts {
                callables: vec![callable(None, "close_order", 3, 6)],
                ..CallFacts::default()
            },
            consumers: vec![],
            producers: vec![(5, "order.closed")],
        },
    ];
    let rule = MarkRule {
        extends: Some("BaseCommand".into()),
        method: Some("handle".into()),
        ..mark(MarkRole::Entry, "command")
    };
    let g = build_with(&[rule], &[], &files);
    assert_eq!(
        names(&g),
        vec!["Cmd.handle", "SubCmd.handle", "close_order"]
    );
    assert_eq!(g.call_mark_hits(), &[(0, 2)]);
}

/// The test filter applies to a declared entry or sink like to any other: it is left out and
/// counted in `hidden`, not shown.
#[test]
fn a_declared_entry_and_sink_obey_the_hide_filter() {
    let mut files = actions();
    files[0].producers = vec![(5, "order.closed")];
    let g = build_with(&[entry_rule()], &[], &files);
    let rev = |hide: &dyn Fn(&ContractNode) -> bool| {
        g.trace_flow(
            FlowEntry::Topic("order.closed"),
            FlowDirection::Reverse,
            FlowBounds::default(),
            hide,
        )
    };
    let shown = rev(&|_| false);
    assert_eq!(shown.hops.len(), 1);
    assert_eq!(shown.hidden, 0);
    let hidden = rev(&|n| n.name == "CloseOrder");
    assert!(hidden
        .hops
        .iter()
        .all(|h| h.steps.iter().all(|s| s.node.name != "CloseOrder")));
    assert_eq!(hidden.hidden, 1);

    let sink = step_sink("sinks/**");
    let g = build_with(&[sink], &[], &steps());
    let fwd = |hide: &dyn Fn(&ContractNode) -> bool| {
        g.trace_flow(
            FlowEntry::Topic("order.close_requested"),
            FlowDirection::Forward,
            FlowBounds::default(),
            hide,
        )
    };
    let has_step = |t: &FlowTrace<'_>| {
        t.hops
            .iter()
            .any(|h| h.steps.iter().any(|s| s.node.name == "Step.execute"))
    };
    assert!(has_step(&fwd(&|_| false)));
    let hidden = fwd(&|n| n.name == "Step.execute");
    assert!(!has_step(&hidden));
    assert_eq!(hidden.hidden, 1);
}

/// A chain that starts or ends at a declared callable is at most `heuristic`: the mark is the
/// project's claim, whatever the call edges say.
#[test]
fn a_chain_at_a_declared_callable_is_at_most_heuristic() {
    let mut files = actions();
    files[0].producers = vec![(5, "order.closed")];
    let g = build_with(&[entry_rule()], &[], &files);
    let trace = g.trace_flow(
        FlowEntry::Topic("order.closed"),
        FlowDirection::Reverse,
        FlowBounds::default(),
        &|_| false,
    );
    let hop = &trace.hops[0];
    let last = hop.steps.last().expect("steps");
    assert_eq!(last.confidence, EdgeConfidence::Exact);
    assert_eq!(last.strength(), EdgeConfidence::Heuristic);
    assert_eq!(hop.confidence, EdgeConfidence::Heuristic);
    assert_eq!(hop.chain_confidence, EdgeConfidence::Heuristic);
}
