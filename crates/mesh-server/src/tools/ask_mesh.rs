//! `ask_mesh` PROTOTYPE (cargo feature `ask-mesh`, never in the default build): one
//! structured "follow an event" question, answered from the `trace_flow` engine in a short
//! form. Hops with the same steps are printed once, each file path once, each step with
//! the source line that proves it, then what the walk did not cover.

use crate::protocol::RequestMeta;
use crate::tools::smart_search::SmartSearchTool;
use crate::tools::trace_flow::Direction;
use crate::tools::{McpTool, ToolError, ToolOutput};
use mesh_core::member_consts::{identifier_is_credential_named, literal_is_credential};
use mesh_core::{
    AppState, CompactStr, EdgeConfidence, FlowBounds, FlowDirection, FlowEnd, FlowEntry, FlowLimit,
    FlowNext, FlowOutcome, FlowStep, FlowStepKind, FlowTrace, RepoId, ValidatedScope,
    MAX_EVENT_DEPTH,
};
use mesh_parsers::{AstGuard, MarkdownFormatter};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

/// Default size of one answer, in bytes. The first sequence of a page is always printed.
const BUDGET: usize = 5_000;
const EXTRACT_CHARS: usize = 90;
const NAME_CHARS: usize = 80;
const LISTED_NAMES: usize = 6;
/// Lines above a consume or produce site searched for the topic.
const TOPIC_LOOKBACK: usize = 3;
/// Lines below a consume or produce site searched for the topic, within the node's span.
const TOPIC_LOOKAHEAD: usize = 40;
const COPIES_PER_PAGE: usize = 100;
const WITHHELD: &str = "(line withheld: credential-shaped text)";

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskMeshArgs {
    #[schemars(
        with = "String",
        description = "The event / topic / queue / stream to follow (ex: 'order.requested' or 'kafka:orders'). DO NOT pass a file path, a route, a handler or a free-text question."
    )]
    pub event: CompactStr,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "forward (default, downstream): what consuming the event triggers. reverse (upstream): what ends up publishing it."
    )]
    pub direction: Option<Direction>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        range(min = 1, max = 5),
        description = "Event levels chained through topics (default 3, clamped to 1..5)."
    )]
    pub event_depth: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Follow sites in test files (default false: left out and counted).")]
    pub include_tests: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Paging: the `offset` an answer gave. Skips sequences, or with `expand` skips copies."
    )]
    pub offset: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "A sequence number (3 for S3): lists the locations of every copy of that sequence. Use only when an answer says copies are not listed."
    )]
    pub expand: Option<u32>,

    #[serde(default)]
    #[schemars(skip)]
    pub _meta: Option<RequestMeta>,
}

pub struct AskMeshTool;

impl McpTool for AskMeshTool {
    const NAME: &'static str = "ask_mesh";
    const DESCRIPTION: &'static str = "Follow one event through the whole workspace in ONE call: every statically resolved hop (consume -> calls -> publish -> next consumers, or the reverse), repeated hops printed once, each step with its file:line and the source line, then what the walk did not cover. The source lines are read from disk at call time, so do not re-open them only to confirm the step. DO NOT USE for a route or handler entry (use trace_flow), gRPC callers (use analyze_grpc) or imports (use find_dependents). It never proves absence: a topic built at runtime or a root that is not indexed is not seen.";
    type Args = AskMeshArgs;

    fn meta(args: &Self::Args) -> Option<&RequestMeta> {
        args._meta.as_ref()
    }

    fn subject(args: &Self::Args) -> Option<&str> {
        Some(args.event.as_str())
    }

    fn run(args: &Self::Args, state: &AppState) -> Result<ToolOutput, ToolError> {
        let event = args.event.trim();
        if event.is_empty() {
            return Err((-32602, "`event` must not be empty".to_string()));
        }
        let snapshot = state.snapshot();
        let graph = &snapshot.contract_graph;
        let include_tests = args.include_tests.unwrap_or(false);
        let hide = |n: &mesh_core::ContractNode| {
            !include_tests && mesh_core::is_test_node(n, &state.allowed_roots)
        };
        let direction = match args.direction {
            Some(Direction::Reverse) => FlowDirection::Reverse,
            _ => FlowDirection::Forward,
        };
        let bounds = FlowBounds::clamped(None, args.event_depth.map(|v| v as usize), None);
        let mut trace = graph.trace_flow(FlowEntry::Topic(event), direction, bounds, &hide);
        trace.target = CompactStr::new(event);
        let health = &snapshot.health;
        let notes: Vec<String> = [health.credential_gap_note(), health.site_cap_gap_note()]
            .into_iter()
            .flatten()
            .collect();
        let text = Renderer::new(&trace, &state.allowed_roots).render(
            args.offset.unwrap_or(0) as usize,
            args.expand.map(|v| v as usize),
            &notes,
        )?;
        Ok(ToolOutput::text(
            crate::tools::analyze_impact::with_literal_clash_note(text, graph, event),
        ))
    }
}

/// A step location: file (as an index into `Renderer::paths`) and line.
type Place = (usize, usize);

/// Says nothing of its own: every counterpart of the topic was met earlier. `DepthLimit(0)` is
/// that too (the engine reports it past `event_depth` when nothing is left to expand).
/// `HopLimit` without a capped trace is the same: the engine leaves an empty continuation when
/// every counterpart was already met, and reads it as the hop cap only afterwards.
fn repeats(o: &FlowOutcome, capped: bool) -> bool {
    matches!(o, FlowOutcome::AlreadyTraced | FlowOutcome::DepthLimit(0))
        || (!capped && matches!(o, FlowOutcome::HopLimit))
}

/// What a topic led to where it was first expanded; repeating hops share it.
fn first_outcomes<'a>(trace: &'a FlowTrace) -> BTreeMap<&'a str, &'a FlowOutcome> {
    let mut out = BTreeMap::new();
    for next in trace.hops.iter().flat_map(|h| &h.next) {
        if !repeats(&next.outcome, trace.capped) {
            out.entry(next.topic.as_str()).or_insert(&next.outcome);
        }
    }
    out
}

/// The outcome a hop shows: its own, or for a repeat the one first seen for the topic.
fn shared<'a>(
    first: &BTreeMap<&str, &'a FlowOutcome>,
    next: &'a FlowNext,
    capped: bool,
) -> &'a FlowOutcome {
    if repeats(&next.outcome, capped) {
        first
            .get(next.topic.as_str())
            .copied()
            .unwrap_or(&FlowOutcome::AlreadyTraced)
    } else {
        &next.outcome
    }
}

/// Hops with the same steps, ends and next topics.
struct Group {
    /// Hop indexes in trace order; the first one is printed.
    members: Vec<usize>,
}

struct Renderer<'a, 'g> {
    trace: &'a FlowTrace<'g>,
    roots: &'a [PathBuf],
    /// Every file a step names: `(repo, absolute path)`.
    paths: Vec<(RepoId, PathBuf)>,
    path_ids: HashMap<(RepoId, PathBuf), usize>,
    lines: HashMap<usize, Option<Vec<String>>>,
    unread: BTreeSet<Place>,
    withheld: BTreeSet<Place>,
    groups: Vec<Group>,
    /// Topic -> the groups whose first step is on it.
    by_topic: BTreeMap<String, BTreeSet<usize>>,
}

/// The files of one answer, numbered in order of first use.
#[derive(Default, Clone)]
struct Files(Vec<usize>);

impl Files {
    fn tag(&mut self, path: usize) -> String {
        let n = match self.0.iter().position(|&p| p == path) {
            Some(i) => i,
            None => {
                self.0.push(path);
                self.0.len() - 1
            }
        };
        format!("F{}", n + 1)
    }
}

fn clean(name: &str) -> String {
    MarkdownFormatter::clamp_chars(&name.replace(['`', '\n', '\r'], "'"), NAME_CHARS)
}

fn listed(items: &[String]) -> String {
    let mut out = items
        .iter()
        .take(LISTED_NAMES)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if items.len() > LISTED_NAMES {
        out.push_str(&format!(" (+{} more)", items.len() - LISTED_NAMES));
    }
    out
}

fn outcome_class(o: &FlowOutcome) -> &'static str {
    match o {
        FlowOutcome::Followed(_) | FlowOutcome::AlreadyTraced | FlowOutcome::DepthLimit(0) => {
            "followed"
        }
        FlowOutcome::NoCounterpart => "none",
        FlowOutcome::DepthLimit(_) => "depth",
        FlowOutcome::HopLimit => "hops",
    }
}

impl<'a, 'g> Renderer<'a, 'g> {
    fn new(trace: &'a FlowTrace<'g>, roots: &'a [PathBuf]) -> Self {
        let first = first_outcomes(trace);
        let mut keys: HashMap<String, usize> = HashMap::new();
        let mut groups: Vec<Group> = Vec::new();
        let mut group_of: Vec<usize> = Vec::with_capacity(trace.hops.len());
        for (i, hop) in trace.hops.iter().enumerate() {
            let steps: Vec<_> = hop
                .steps
                .iter()
                .map(|s| {
                    (
                        s.kind as u8,
                        s.node.name.as_str(),
                        s.topic.as_deref(),
                        s.confidence.label(),
                        s.within.map(|c| c.name.as_str()),
                    )
                })
                .collect();
            let next: Vec<_> = hop
                .next
                .iter()
                .map(|n| {
                    // The same topic is expanded once: which copy carried it is no difference.
                    (
                        n.topic.as_str(),
                        outcome_class(shared(&first, n, trace.capped)),
                        n.more > 0,
                    )
                })
                .collect();
            let key = format!(
                "{:?}",
                (hop.fallback, hop.end.map(|e| e as u8), steps, next)
            );
            let g = *keys.entry(key).or_insert_with(|| {
                groups.push(Group {
                    members: Vec::new(),
                });
                groups.len() - 1
            });
            groups[g].members.push(i);
            group_of.push(g);
        }
        let mut by_topic: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        for (i, hop) in trace.hops.iter().enumerate() {
            if let Some(topic) = hop.steps.first().and_then(|s| s.topic.as_deref()) {
                by_topic
                    .entry(topic.to_string())
                    .or_default()
                    .insert(group_of[i]);
            }
            for next in &hop.next {
                if let FlowOutcome::Followed(ids) = &next.outcome {
                    by_topic
                        .entry(next.topic.to_string())
                        .or_default()
                        .extend(ids.iter().filter_map(|&c| group_of.get(c)));
                }
            }
        }
        Self {
            trace,
            roots,
            paths: Vec::new(),
            path_ids: HashMap::new(),
            lines: HashMap::new(),
            unread: BTreeSet::new(),
            withheld: BTreeSet::new(),
            groups,
            by_topic,
        }
    }

    fn path_id(&mut self, repo: RepoId, path: &Path) -> usize {
        let key = (repo, path.to_path_buf());
        if let Some(&id) = self.path_ids.get(&key) {
            return id;
        }
        self.paths.push(key.clone());
        self.path_ids.insert(key, self.paths.len() - 1);
        self.paths.len() - 1
    }

    /// Where a step is proved: the call expression for a call, else the site.
    fn proof(&mut self, step: &FlowStep) -> Place {
        match (step.call_file, step.call_line) {
            (Some(file), Some(line)) => (self.path_id(step.node.repo_id, file), line),
            _ => (
                self.path_id(step.node.repo_id, &step.node.file_path),
                step.node.line_start,
            ),
        }
    }

    /// The source line at `place`, masked. Read through the sandbox jail and the size budget.
    /// `probe`: a line looked up only to find the topic, whose absence is not a read failure.
    fn extract(&mut self, place: Place, probe: bool) -> Option<String> {
        let (path_id, line) = place;
        let path = self.paths.get(path_id)?.1.clone();
        let roots = self.roots;
        let content = self.lines.entry(path_id).or_insert_with(|| {
            let scope = ValidatedScope::resolve(path.to_str()?, roots).ok()?;
            let real = scope.as_path();
            let meta = std::fs::metadata(real).ok()?;
            if !AstGuard::within_size_budget(real, &meta) {
                return None;
            }
            let text = String::from_utf8(std::fs::read(real).ok()?).ok()?;
            Some(text.lines().map(str::to_string).collect())
        });
        let raw = content
            .as_ref()
            .and_then(|l| l.get(line.checked_sub(1)?))
            .map(|l| l.trim().to_string())
            .filter(|l| !l.is_empty());
        let Some(raw) = raw else {
            if !probe {
                self.unread.insert(place);
            }
            return None;
        };
        let masked = mask_extract(&raw, is_code(&path));
        if masked == WITHHELD {
            self.withheld.insert(place);
        }
        Some(MarkdownFormatter::clamp_chars(
            &masked.replace('`', "'"),
            EXTRACT_CHARS,
        ))
    }

    /// A consume or produce site is often the method line (the topic sits in the decorator
    /// above) or a whole function (the `subscribe("topic")` is in its body): when the site line
    /// does not name the topic, the nearest line that does, three above or within the node's
    /// next `TOPIC_LOOKAHEAD` lines, is shown with its own line number.
    fn topic_line(&mut self, step: &FlowStep, place: Place, code: &str) -> String {
        if !matches!(step.kind, FlowStepKind::Consume | FlowStepKind::Produce) {
            return String::new();
        }
        let Some(topic) = step.topic.as_deref() else {
            return String::new();
        };
        let needle = topic
            .split(" (")
            .next()
            .and_then(|t| t.rsplit(':').next())
            .unwrap_or("")
            .to_lowercase();
        if needle.is_empty() || code.to_lowercase().contains(&needle) {
            return String::new();
        }
        let above = (1..=TOPIC_LOOKBACK).filter_map(|back| place.1.checked_sub(back));
        let last = step.node.line_end.min(place.1 + TOPIC_LOOKAHEAD);
        let below = place.1 + 1..=last;
        for line in above.filter(|&l| l > 0).chain(below) {
            if let Some(found) = self.extract((place.0, line), true) {
                if found.to_lowercase().contains(&needle) {
                    return format!(" ; topic line `{found}` (:{line})");
                }
            }
        }
        String::new()
    }

    /// One sequence: header, one line per step with its proof, what follows.
    fn block(&mut self, g: usize, files: &mut Files, copies: usize) -> String {
        let Some(hop) = self.groups[g]
            .members
            .first()
            .and_then(|&i| self.trace.hops.get(i))
        else {
            return String::new();
        };
        let forward = self.trace.direction == FlowDirection::Forward;
        let mut out = format!(
            "\nS{} (level {}{}{})\n",
            g + 1,
            hop.level,
            if copies > 1 {
                format!(", {copies} copies")
            } else {
                String::new()
            },
            if hop.fallback {
                ", GUESS: same file, no call path"
            } else {
                ""
            }
        );
        for step in &hop.steps {
            let (verb, name) = match step.kind {
                FlowStepKind::Consume => ("consume", step.topic.as_deref()),
                FlowStepKind::Produce => ("produce", step.topic.as_deref()),
                FlowStepKind::Call if forward => ("call", None),
                FlowStepKind::Call => ("called by", None),
                FlowStepKind::Route => ("route", None),
                FlowStepKind::Cron => ("cron", None),
                FlowStepKind::Handler => ("handler", None),
            };
            let name = clean(name.unwrap_or(step.node.name.as_str()));
            let within = step
                .within
                .map(|c| format!(" in `{}`", clean(&c.name)))
                .unwrap_or_default();
            let weak = match step.confidence {
                EdgeConfidence::Exact => String::new(),
                other => format!(" [{}]", other.label()),
            };
            let place = self.proof(step);
            let mut at = format!("{}:{}", files.tag(place.0), place.1);
            if step.kind == FlowStepKind::Call {
                let decl = self.path_id(step.node.repo_id, &step.node.file_path);
                at.push_str(&format!(
                    " (decl {}:{})",
                    files.tag(decl),
                    step.node.line_start
                ));
            }
            let code = match self.extract(place, false) {
                Some(code) => {
                    let topic_line = self.topic_line(step, place, &code);
                    format!(" | `{code}`{topic_line}")
                }
                None => " | (line not read)".to_string(),
            };
            out.push_str(&format!("  {verb} `{name}`{within}{weak} {at}{code}\n"));
        }
        match hop.end {
            Some(FlowEnd::ChainEnd) => out.push_str(if forward {
                "  -> end: no onward publish statically resolved\n"
            } else {
                "  -> end: no entry statically resolved\n"
            }),
            Some(FlowEnd::CallDepthLimit) => {
                out.push_str("  -> CUT by call_depth, not an end\n");
            }
            Some(FlowEnd::Origin) => out.push_str("  -> origin\n"),
            None => {}
        }
        let first = first_outcomes(self.trace);
        for next in &hop.next {
            let what = match shared(&first, next, self.trace.capped) {
                FlowOutcome::Followed(_)
                | FlowOutcome::AlreadyTraced
                | FlowOutcome::DepthLimit(0) => match self.by_topic.get(next.topic.as_str()) {
                    Some(ids) if !ids.is_empty() => ids
                        .iter()
                        .map(|i| format!("S{}", i + 1))
                        .collect::<Vec<_>>()
                        .join(", "),
                    _ => "already traced above".to_string(),
                },
                FlowOutcome::NoCounterpart => format!(
                    "no {} statically resolved",
                    if forward { "consumer" } else { "producer" }
                ),
                FlowOutcome::DepthLimit(n) => format!("CUT by event_depth ({n} not followed)"),
                FlowOutcome::HopLimit => "CUT by the hop limit".to_string(),
            };
            let more = if next.more > 0 {
                format!(" (CUT: +{} not followed, fan_out)", next.more)
            } else {
                String::new()
            };
            out.push_str(&format!("  -> `{}`: {what}{more}\n", clean(&next.topic)));
        }
        out
    }

    /// The distinct location sets of a group's hops, the printed one first: the proving lines,
    /// plus each callee declaration when `decls` (`expand`).
    fn copies(&mut self, g: usize, decls: bool) -> Vec<Vec<Place>> {
        let trace = self.trace;
        let members = self.groups[g].members.clone();
        let mut out: Vec<Vec<Place>> = Vec::new();
        let mut seen: BTreeSet<Vec<Place>> = BTreeSet::new();
        for i in members {
            let Some(hop) = trace.hops.get(i) else {
                continue;
            };
            let mut places: Vec<Place> = Vec::new();
            for step in &hop.steps {
                places.push(self.proof(step));
                if decls && step.kind == FlowStepKind::Call {
                    let file = self.path_id(step.node.repo_id, &step.node.file_path);
                    places.push((file, step.node.line_start));
                }
            }
            if seen.insert(places.clone()) {
                out.push(places);
            }
        }
        out
    }

    fn copy_text(copy: &[Place], files: &mut Files) -> String {
        let mut out = String::new();
        let mut last = None;
        for &(path, line) in copy {
            if last == Some(path) {
                out.push_str(&format!(",{line}"));
            } else {
                if last.is_some() {
                    out.push(' ');
                }
                out.push_str(&format!("{}:{line}", files.tag(path)));
                last = Some(path);
            }
        }
        out
    }

    fn file_table(&self, files: &Files) -> String {
        let mut out = String::from("\nFiles\n");
        for (n, &id) in files.0.iter().enumerate() {
            let Some((repo, path)) = self.paths.get(id) else {
                continue;
            };
            let rel = self
                .roots
                .get(*repo as usize)
                .and_then(|root| path.strip_prefix(root).ok())
                .map_or_else(|| path.display().to_string(), MarkdownFormatter::slash_path);
            out.push_str(&format!(
                "F{} {}{rel}\n",
                n + 1,
                MarkdownFormatter::root_prefix(*repo, self.roots)
            ));
        }
        out
    }

    /// What the walk did not cover. Never says the answer is complete.
    fn limits(&self, notes: &[String]) -> String {
        let trace = self.trace;
        let forward = trace.direction == FlowDirection::Forward;
        let mut cuts: Vec<String> = Vec::new();
        if !trace.unexpanded.is_empty() {
            cuts.push(format!(
                "event_depth {} left {} site(s) not expanded{}",
                trace.bounds.event_depth,
                trace.unexpanded.len(),
                if trace.bounds.event_depth < MAX_EVENT_DEPTH {
                    format!(" (retry with event_depth {})", trace.bounds.event_depth + 1)
                } else {
                    String::new()
                }
            ));
        }
        let deep = trace
            .limits
            .iter()
            .filter(|l| matches!(l, FlowLimit::CallDepth(_)))
            .count();
        if deep > 0 {
            cuts.push(format!("call_depth at {deep} callable(s)"));
        }
        let wide: usize = trace
            .limits
            .iter()
            .filter_map(|l| match l {
                FlowLimit::FanOut(_, _, more) => Some(*more),
                _ => None,
            })
            .sum();
        // Counterparts left out past fan_out, once per topic (copies of a hop repeat it).
        let past_fan_out: usize = trace
            .hops
            .iter()
            .flat_map(|h| &h.next)
            .filter(|n| n.more > 0)
            .map(|n| (n.topic.as_str(), n.more))
            .collect::<BTreeSet<_>>()
            .iter()
            .map(|(_, more)| more)
            .sum();
        let wide = wide + past_fan_out;
        if wide + trace.entries_more > 0 {
            cuts.push(format!(
                "fan_out left {} branch(es) not followed",
                wide + trace.entries_more
            ));
        }
        if trace.capped {
            cuts.push("the hop limit stopped the walk".to_string());
        }
        let mut out = String::from("\nLimits\n");
        if cuts.is_empty() {
            out.push_str(
                "- No walk bound was hit. This covers only what is statically resolved.\n",
            );
        } else {
            out.push_str(&format!(
                "- WALK CUT: {}. trace_flow takes call_depth and fan_out.\n",
                cuts.join("; ")
            ));
        }
        let open: BTreeSet<String> = trace
            .hops
            .iter()
            .flat_map(|h| &h.next)
            .filter(|n| matches!(n.outcome, FlowOutcome::NoCounterpart))
            .map(|n| format!("`{}`", clean(&n.topic)))
            .collect();
        if !open.is_empty() {
            let open: Vec<String> = open.into_iter().collect();
            out.push_str(&format!(
                "- No {} statically resolved (not proof of absence): {}\n",
                if forward { "consumer" } else { "producer" },
                listed(&open)
            ));
        }
        let weak: Vec<String> = self
            .groups
            .iter()
            .enumerate()
            .filter(|(_, g)| {
                g.members.iter().any(|&i| {
                    trace.hops.get(i).is_some_and(|h| {
                        h.fallback || !matches!(h.confidence, EdgeConfidence::Exact)
                    })
                })
            })
            .map(|(i, _)| format!("S{}", i + 1))
            .collect();
        if !weak.is_empty() {
            out.push_str(&format!(
                "- Heuristic, ambiguous or guessed, check before relying: {}\n",
                listed(&weak)
            ));
        }
        if trace.hidden > 0 {
            out.push_str(&format!(
                "- {} test site(s) left out (include_tests).\n",
                trace.hidden
            ));
        }
        for note in notes {
            out.push_str(&format!("- {note}.\n"));
        }
        out
    }

    fn render(
        mut self,
        offset: usize,
        expand: Option<usize>,
        notes: &[String],
    ) -> Result<String, ToolError> {
        let direction = if self.trace.direction == FlowDirection::Forward {
            "forward"
        } else {
            "reverse"
        };
        let target = clean(&self.trace.target);
        let mut head = format!("## ask_mesh `{target}` ({direction})\n");
        if self.trace.hops.is_empty() {
            head.push_str(&format!(
                "No {} site statically resolved for this event across {} indexed root(s). This is not proof of absence: the name may be built at runtime or live in a root that is not indexed. Pass the exact event name.\n",
                if direction == "forward" { "consumer" } else { "producer" },
                self.roots.len()
            ));
            head.push_str(&self.limits(notes));
            return Ok(head);
        }
        let total = self.groups.len();
        if let Some(n) = expand {
            let Some(g) = n.checked_sub(1).filter(|&g| g < total) else {
                return Err((-32602, format!("`expand` must be from 1 to {total}")));
            };
            let copies = self.copies(g, true);
            let mut files = Files::default();
            let block = self.block(g, &mut files, copies.len());
            let mut list = String::new();
            let end = copies.len().min(offset.saturating_add(COPIES_PER_PAGE));
            for (i, copy) in copies.iter().enumerate().take(end).skip(offset) {
                list.push_str(&format!(
                    "  copy {}: {}\n",
                    i + 1,
                    Self::copy_text(copy, &mut files)
                ));
            }
            if end < copies.len() {
                list.push_str(&format!(
                    "More copies: same call with `offset: {end}` ({} left).\n",
                    copies.len() - end
                ));
            }
            return Ok(format!("{head}{}{block}{list}", self.file_table(&files)));
        }
        head.push_str(&format!(
            "{} hop(s), {total} distinct sequence(s). A sequence groups hops with the same step names and next topics (their code is not compared); lines shown are the first copy's.\n",
            self.trace.hops.len()
        ));
        if offset >= total {
            return Err((-32602, format!("`offset` must be below {total}")));
        }
        let limits = self.limits(notes);
        // Room for the paging footer and the extract counts.
        const FOOTER: usize = 260;
        let fixed = head.len() + limits.len() + FOOTER;
        let mut files = Files::default();
        let mut shown: Vec<(usize, String, Vec<Vec<Place>>)> = Vec::new();
        let mut used = 0;
        for g in offset..total {
            let copies = self.copies(g, false);
            let mut trial = files.clone();
            let mut block = self.block(g, &mut trial, copies.len());
            if copies.len() > 1 {
                block.push_str(&Self::hidden_copies(g, copies.len() - 1));
            }
            let size = used + block.len();
            if !shown.is_empty() && fixed + size + self.file_table(&trial).len() > BUDGET {
                break;
            }
            used = size;
            files = trial;
            shown.push((g, block, copies));
        }
        // Copy locations are listed only where they still fit.
        for (g, block, copies) in &mut shown {
            if copies.len() < 2 {
                continue;
            }
            let mut trial = files.clone();
            let rest: Vec<String> = copies
                .iter()
                .skip(1)
                .map(|c| Self::copy_text(c, &mut trial))
                .collect();
            let line = format!("  also at: {}\n", rest.join("; "));
            let hidden = Self::hidden_copies(*g, copies.len() - 1);
            let size = used - hidden.len() + line.len();
            if fixed + size + self.file_table(&trial).len() <= BUDGET {
                used = size;
                files = trial;
                block.truncate(block.len() - hidden.len());
                block.push_str(&line);
            }
        }
        let end = offset + shown.len();
        let mut out = head;
        out.push_str(&self.file_table(&files));
        for (_, block, _) in &shown {
            out.push_str(block);
        }
        out.push_str(&limits);
        // Counted over the printed lines only: later pages are not read.
        if !self.unread.is_empty() {
            out.push_str(&format!(
                "- {} printed step line(s) could not be read (file changed or too large).\n",
                self.unread.len()
            ));
        }
        if !self.withheld.is_empty() {
            out.push_str(&format!(
                "- {} source line(s) withheld as credential-shaped.\n",
                self.withheld.len()
            ));
        }
        if offset > 0 || end < total {
            out.push_str(&format!(
                "- PARTIAL: sequences S{}-S{end} of {total} shown.{}\n",
                offset + 1,
                if end < total {
                    format!(" Next: same call with `offset: {end}`.")
                } else {
                    String::new()
                }
            ));
        }
        Ok(out)
    }

    fn hidden_copies(g: usize, n: usize) -> String {
        format!(
            "  {n} more copy(ies) NOT listed: same call with `expand: {}`\n",
            g + 1
        )
    }
}

fn is_code(path: &Path) -> bool {
    !matches!(
        path.extension().and_then(|e| e.to_str()),
        Some("yaml" | "yml" | "properties" | "env" | "json" | "toml" | "xml" | "conf" | "ini")
    )
}

/// A source line fit to be printed (commandment 5): `smart_search`'s line rule, then every
/// quoted literal that looks like a credential or is assigned to a credential-named key, and
/// the whole line withheld when a word of it still looks like one.
fn mask_extract(line: &str, is_code: bool) -> String {
    let line = SmartSearchTool::redact_sensitive_line(line, is_code);
    let mut out = String::with_capacity(line.len());
    let mut rest = line.as_str();
    while let Some(open) = rest.find(['"', '\'', '`']) {
        let quote = rest.as_bytes()[open];
        let body = &rest[open + 1..];
        let mut escaped = false;
        let close = body.bytes().position(|b| {
            let end = b == quote && !escaped;
            escaped = b == b'\\' && !escaped;
            end
        });
        let Some(close) = close else {
            break;
        };
        out.push_str(&rest[..=open]);
        let literal = &body[..close];
        if literal_is_credential(literal) || (!literal.is_empty() && follows_credential_key(&out)) {
            out.push_str(mesh_core::PropertyRegistry::REDACTED_PLACEHOLDER);
        } else {
            out.push_str(literal);
        }
        out.push(char::from(quote));
        rest = &body[close + 1..];
    }
    out.push_str(rest);
    let secret_word = out.split_whitespace().any(|word| {
        literal_is_credential(word.trim_matches(|c: char| "\"'`,;()[]{}<>".contains(c)))
    });
    if secret_word {
        WITHHELD.to_string()
    } else {
        out
    }
}

/// Whether `before` (ending with the opening quote) reads `apiKey: "` or `token = "`.
fn follows_credential_key(before: &str) -> bool {
    let head = before[..before.len() - 1].trim_end();
    let Some(head) = head.strip_suffix([':', '=']) else {
        return false;
    };
    let head = head.trim_end().trim_end_matches(['"', '\'', '!', '?']);
    let start = head
        .rfind(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
        .map_or(0, |i| {
            i + head[i..].chars().next().map_or(1, char::len_utf8)
        });
    let key = &head[start..];
    !key.is_empty() && identifier_is_credential_named(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mask_extract_hides_inline_secrets_and_keeps_code() {
        // Built at runtime: GitHub push protection rejects key-shaped literals.
        let weak = ["hunt", "er2-prod"].concat();
        let url = format!("amqp://svc:{weak}@broker/vhost");
        for line in [
            format!("bus.publish('order.created', {{ apiKey: '{weak}' }})"),
            format!("client.connect(\"{url}\").emit('order.created')"),
            format!("emit('order.created') // {url}"),
        ] {
            let masked = mask_extract(&line, true);
            assert!(!masked.contains("er2-prod"), "{masked}");
        }
        for line in [
            "await this.bus.publish('order.created', dto);",
            "@KafkaListener(topics = \"orders\", groupId = \"billing\")",
            "producer.send(new ProducerRecord<>(\"orders\", key, value));",
        ] {
            assert_eq!(mask_extract(line, true), line);
        }
    }
}
