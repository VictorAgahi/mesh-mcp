use crate::protocol::RequestMeta;
use crate::tools::{McpTool, ToolError, ToolOutput};
use mesh_core::routes::{
    django_view_hint, find_routes, missing_prefix_hint, RouteQuery, RouteRank,
};
use mesh_core::{AppState, CompactStr, FlowBounds, FlowDirection, FlowEntry};
use mesh_parsers::{MarkdownFormatter, TraceView};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What `target` names. `auto` (the default): a route when written `VERB /path`,
/// else an event when one matches, else a handler symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    Auto,
    Topic,
    Route,
    Handler,
    Cron,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Forward,
    Reverse,
}

/// How the trace is printed: `places` lists each place once, `hops` hop by hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum View {
    Places,
    Hops,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TraceFlowArgs {
    #[schemars(
        with = "String",
        description = "Where the flow starts: an event / topic / queue / stream name (ex: 'order.requested', 'EVENT_CREATED'), an HTTP route written 'VERB /path' (ex: 'POST /orders'), or a handler / scheduled method as 'Class.method' (ex: 'OrderService.place'). DO NOT pass a file path or a free-text question."
    )]
    pub target: CompactStr,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "What `target` names: auto (default: a 'VERB /path' is a route, else an indexed event, else a handler), topic, route, handler, cron (a scheduled method: a NestJS @Cron / @Interval / @Timeout or Spring @Scheduled schedule when one carries the name, else resolved like a handler)."
    )]
    pub entry_kind: Option<EntryKind>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "forward (default): what handling `target` triggers, entry -> calls -> publish -> next consumers. reverse: what ends up publishing `target`, publish <- callers <- entry <- the producers of what that entry consumes."
    )]
    pub direction: Option<Direction>,

    #[serde(
        default,
        deserialize_with = "event_depth_arg",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        range(min = 1, max = 5),
        description = "Event levels to chain through topics (default 3, 1 to 5; a larger value is clamped to 5, and the header shows the value used). Level 1 is the entry's own hop."
    )]
    pub event_depth: Option<u32>,

    #[serde(
        default,
        deserialize_with = "call_depth_arg",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        range(min = 1, max = 12),
        description = "Longest call path followed inside one hop, entry to publish (default 6, 1 to 12; a larger value is clamped to 12)."
    )]
    pub call_depth: Option<u32>,

    #[serde(
        default,
        deserialize_with = "fan_out_arg",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        range(min = 1, max = 50),
        description = "Callees, consumers, producers or entry sites followed per node (default 20, 1 to 50; a larger value is clamped to 50); the rest is reported as '+K more'."
    )]
    pub fan_out: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "places: each distinct place of the trace once (entries, publishers, intermediate callers, topics) with the hops it appears in; hops: the trace hop by hop. Default: forward, hops; reverse, hops when the whole trace fits one page, else places (the first line says so). Page with `offset` in either view. DO NOT pass an `offset` from one view to the other (it counts hops in `hops`, places in `places`)."
    )]
    pub view: Option<View>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Number of hops (view hops) or places (view places) to skip (default 0). Use the `offset` value given in a previous page's 'More hops' / 'More places' footer, or a place's 'first at offset' with `view: hops`. DO NOT raise the bounds to see more of a long answer; page with `offset`."
    )]
    pub offset: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Follow sites in test files and test-only directories (*.spec.ts, *_test.go, __tests__/, ...). Default false: they are left out and counted."
    )]
    pub include_tests: Option<bool>,

    #[serde(default)]
    #[schemars(skip)]
    pub _meta: Option<RequestMeta>,
}

/// A bound argument: any non-negative integer (clamped later to `1..=max`); anything
/// else is refused with a message naming the argument and its range, never a Rust
/// type name.
fn bound_arg<'de, D: serde::Deserializer<'de>>(
    d: D,
    name: &str,
    max: u32,
) -> Result<Option<u32>, D::Error> {
    match Option::<serde_json::Value>::deserialize(d)? {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) if n.as_u64().is_some() => Ok(n
            .as_u64()
            .map(|v| u32::try_from(v).unwrap_or(u32::MAX))),
        Some(other) => Err(serde::de::Error::custom(format!(
            "`{name}` must be a whole number from 1 to {max} (larger values are clamped to {max}), got {other}"
        ))),
    }
}

fn event_depth_arg<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    bound_arg(d, "event_depth", mesh_core::MAX_EVENT_DEPTH as u32)
}

fn call_depth_arg<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    bound_arg(d, "call_depth", mesh_core::MAX_CALL_DEPTH as u32)
}

fn fan_out_arg<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    bound_arg(d, "fan_out", mesh_core::MAX_FAN_OUT as u32)
}

pub struct TraceFlowTool;

impl McpTool for TraceFlowTool {
    const NAME: &'static str = "trace_flow";
    const DESCRIPTION: &'static str = "What does this event, route, handler or scheduled method trigger, and what ends up publishing this event? End-to-end event flow chains, hop by hop: from an event/topic, an HTTP route (`VERB /path`), a handler or a scheduled method, each hop goes entry site -> every resolved intra-repository call (callee declaration path:line and call-site path:line) -> the publish it reaches, then continues at that topic's consumers (forward), or runs backwards from a publish to the entries that reach it and the producers upstream of them (reverse). Every step has a place to check (`F<n>:<line>`, the files listed once under `Files`) and a confidence (exact / heuristic / ambiguous); a chain is as strong as its weakest hop. Hops with the same steps are printed once (`= S<n>` lines give the other places); a page is about 5 KB. Calls are resolved without a type checker (this.m(), injected fields, imports, interface implementations); a hop with no resolved call path falls back on producers declared in the entry's own file, labelled heuristic. 'Chain end' means the end of the STATICALLY RESOLVED chain (a runtime-built topic, a registry, an unindexed root may continue it), never proof that nothing follows; 'Depth limit reached' is a bound, not an end. An event answer ends with the message-like calls (publish / consume idioms found by a broker-agnostic scan) in the files it shows that the graph did not bind, as path:line, and the share of the workspace's such calls that it did bind: read those, or grep the event name; the section is a lead, not a proof that nothing else exists. Bounded by event_depth, call_depth, fan_out; paged by hop with `offset`. A forward trace prints hops. A reverse trace whose hops need more than one page prints its distinct places instead (each callable once, grouped by role, with the hops it appears in); `view: hops` always prints the hops, `view: places` the places, in either direction. DO NOT USE for the flat list of every producer and consumer of an event or a gRPC impact (use analyze_impact), for 'who calls this gRPC method' (use analyze_grpc), or for imports (use find_dependents). It does NOT follow HTTP client calls across repositories, dynamic dispatch through reflection or runtime registries, or calls through local variables.";
    type Args = TraceFlowArgs;

    fn meta(args: &Self::Args) -> Option<&RequestMeta> {
        args._meta.as_ref()
    }

    fn truncation_hint(args: &Self::Args, _state: &AppState) -> Option<String> {
        Some(format!(
            "Flow trace for '{}' exceeds payload budget. Page with `offset`, or lower `event_depth` / `fan_out`.",
            args.target
        ))
    }

    fn subject(args: &Self::Args) -> Option<&str> {
        Some(args.target.as_str())
    }

    fn run(args: &Self::Args, state: &AppState) -> Result<ToolOutput, ToolError> {
        let snapshot = state.snapshot();
        let graph = &snapshot.contract_graph;
        let target = args.target.trim();
        if mesh_core::normalize_topic_key(target).is_empty() {
            return Err((-32602, "`target` must not be empty".to_string()));
        }
        let include_tests = args.include_tests.unwrap_or(false);
        let hide = |n: &mesh_core::ContractNode| {
            !include_tests && mesh_core::is_test_node(n, &state.allowed_roots)
        };
        let direction = match args.direction {
            Some(Direction::Reverse) => FlowDirection::Reverse,
            _ => FlowDirection::Forward,
        };
        let bounds = FlowBounds::clamped(
            args.call_depth.map(|v| v as usize),
            args.event_depth.map(|v| v as usize),
            args.fan_out.map(|v| v as usize),
        );
        let route = RouteQuery::parse_target(target);
        let kind = match args.entry_kind.unwrap_or(EntryKind::Auto) {
            EntryKind::Auto if route.is_some() => EntryKind::Route,
            k => k,
        };
        let mut prefix_hint = None;
        let entry = match kind {
            EntryKind::Route => {
                let Some(route) = route else {
                    return Err((
                        -32602,
                        format!(
                            "`{target}` is not a route: write it 'VERB /path' (ex: 'POST /orders')"
                        ),
                    ));
                };
                let (hits, _) = find_routes(
                    graph,
                    &route,
                    &state.http_prefixes,
                    None,
                    include_tests,
                    &state.allowed_roots,
                    RouteRank::Value,
                );
                if hits.is_empty() {
                    prefix_hint = missing_prefix_hint(
                        graph,
                        &route,
                        &state.http_prefixes,
                        include_tests,
                        &state.allowed_roots,
                    );
                    if let Some(hint) = django_view_hint(graph, include_tests, &state.allowed_roots)
                    {
                        prefix_hint = Some(match prefix_hint {
                            Some(p) => format!("{p} {hint}"),
                            None => hint.to_string(),
                        });
                    }
                }
                FlowEntry::Route(hits.iter().map(|h| h.node.id).collect())
            }
            EntryKind::Handler => FlowEntry::Handler(target),
            EntryKind::Cron => FlowEntry::Cron(target),
            EntryKind::Topic => FlowEntry::Topic(target),
            // One topic match in the engine decides event vs handler.
            EntryKind::Auto => FlowEntry::Auto(target),
        };
        let mut trace = graph.trace_flow(entry, direction, bounds, &hide);
        trace.target = CompactStr::new(target);
        trace.show_spellings(graph);
        let offset = args.offset.unwrap_or(0) as usize;
        // What is appended after the page counts in its budget.
        let health = &snapshot.health;
        let mut gaps: Vec<String> = [
            health.credential_gap_note(),
            health.site_cap_gap_note(),
            health.dispatch_gap_note(),
            health.mark_gap_note(),
        ]
        .into_iter()
        .flatten()
        .map(|note| format!("\n*{note}.*\n"))
        .collect();
        // Counted with the gap notes, so the page budget includes it.
        gaps.extend(prefix_hint.map(|hint| format!("\n*{hint}*\n")));
        // The target names no topic or queue: the rows are on topics that contain it.
        gaps.extend(MarkdownFormatter::contains_only_note(
            target,
            &trace.contains_only,
        ));
        let clash_note = if kind == EntryKind::Topic || kind == EntryKind::Auto {
            crate::tools::analyze_impact::literal_clash_note(graph, target)
        } else {
            None
        };
        // The first page only: a later page would repeat it. A later page of an unforced reverse
        // trace still needs its length, to choose the view the first page chose.
        let first_page_note =
            if offset == 0 || (args.view.is_none() && direction == FlowDirection::Reverse) {
                unbound_note(&trace, target, state, &snapshot)
            } else {
                None
            };
        let unbound = if offset == 0 {
            first_page_note.as_deref()
        } else {
            None
        };
        let side = |note: Option<&str>| {
            gaps.iter().map(String::len).sum::<usize>()
                + clash_note.as_ref().map_or(0, |n| n.len() + 1)
                + note.map_or(0, str::len)
        };
        let (tail, fit_tail) = (side(unbound), side(first_page_note.as_deref()));
        let mut text = {
            let view = match args.view {
                Some(View::Places) => TraceView::Places,
                Some(View::Hops) => TraceView::Hops,
                None => TraceView::Auto,
            };
            MarkdownFormatter::format_flow_view(
                &trace,
                &state.allowed_roots,
                &state.http_prefixes,
                offset,
                (tail, fit_tail),
                view,
            )
        };
        for note in &gaps {
            text.push_str(note);
        }
        text.push_str(unbound.unwrap_or_default());
        let text = if clash_note.is_some() {
            crate::tools::analyze_impact::with_literal_clash_note(text, graph, target)
        } else {
            text
        };
        Ok(ToolOutput::text(text))
    }
}

/// Most bytes the unbound-calls section takes from a flow page (about 5 KB).
const UNBOUND_NOTE_BYTES: usize = 1600;

/// The section naming the message-like calls the graph did not bind in the files of the trace.
fn unbound_note(
    trace: &mesh_core::FlowTrace,
    target: &str,
    state: &AppState,
    snapshot: &mesh_core::MeshSnapshot,
) -> Option<String> {
    let mut files: Vec<std::path::PathBuf> = Vec::new();
    let mut seen: std::collections::HashSet<&std::path::Path> = std::collections::HashSet::new();
    let nodes = trace.entries.iter().copied().chain(
        trace
            .hops
            .iter()
            .flat_map(|h| h.steps.iter().map(|s| s.node)),
    );
    for node in nodes {
        if seen.insert(&node.file_path) {
            files.push(node.file_path.to_path_buf());
        }
    }
    crate::coverage_scan::unbound_section_for(state, snapshot, &files, target, UNBOUND_NOTE_BYTES)
}
