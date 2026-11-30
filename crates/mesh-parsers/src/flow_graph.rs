//! The service map and the `trace_flow` chains of `graph --format html|mermaid` (9.0 ticket T18).
//!
//! Level 1: one node per service (the workspace root when there are several, the package
//! otherwise, the rule of `topology`), one edge per pair of services joined by at least one event
//! channel, labelled `broker:name` (a count when several channels merge). Imports, calls and
//! declarations are never drawn. Level 2: the chain of each channel, the forward `trace_flow` of
//! the chain engine (`ContractGraph::trace_flow`, nothing is re-derived here), hop by hop.
//!
//! Everything is aggregated here, in Rust, into one [`FlowGraph`]; the HTML page only lays it out
//! and draws it (inline script, no network). Every list is sorted and every bound is a count, so
//! two runs give the same bytes. Nothing is cut silently: each cap leaves a notice with the
//! number left out, and a chain stopped by an engine bound says which one. Names pass the shared
//! secret gates (`shown_topic`, `shown_name`, `shown_key`) and the HTML data block is escaped so
//! a name can neither close the script element nor start markup.

use crate::anomalies::{file_line, shown_key, shown_name, REDACTED};
use crate::asyncapi::shown_topic;
use crate::flow_view::mermaid_escape;
use mesh_core::{
    split_qualified_topic_key, Broker, Channel, ContractGraph, ContractNode, EdgeConfidence,
    FlowBounds, FlowDirection, FlowEnd, FlowEntry, FlowLimit, FlowOutcome, FlowStepKind, FlowTrace,
    RepoId, MAX_FLOW_HOPS,
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;

/// Most services drawn; the rest is counted in a notice.
pub const MAX_SERVICES: usize = 60;
/// Most channels listed; the rest is counted per class in a notice.
pub const MAX_CHANNELS: usize = 240;
/// Most channels that carry a chain (the engine runs once per chain).
pub const MAX_CHAINS: usize = 160;
/// Most hops kept per chain; the rest is counted in the chain's notes.
pub const MAX_HOPS: usize = 30;
/// Most steps kept per hop.
pub const MAX_STEPS: usize = 12;
/// Most producer sites named in a chain header.
pub const MAX_PRODUCER_SITES: usize = 6;
/// Most services named in the "no event channel" line.
const MAX_IDLE_NAMES: usize = 30;
/// Longest name or label kept, in characters.
const NAME_CHARS: usize = 96;

#[derive(Debug, Serialize)]
pub struct Service {
    pub name: String,
    pub producers: usize,
    pub consumers: usize,
}

#[derive(Debug, Serialize)]
pub struct ChannelRow {
    /// `kafka:orders`, or the bare key when the broker is not known.
    pub label: String,
    pub broker: String,
    /// `exact` or `heuristic` (broker not known, or a decorator / pattern match).
    pub conf: &'static str,
    /// `linked` (a producer and a consumer in two services), `internal` (one service only),
    /// `producer_only`, `consumer_only`, `unresolved` (a placeholder or wildcard name).
    pub class: &'static str,
    pub producers: Vec<usize>,
    pub consumers: Vec<usize>,
    pub producer_sites: usize,
    pub consumer_sites: usize,
    /// Index into [`FlowGraph::chains`].
    pub chain: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct Edge {
    pub from: usize,
    pub to: usize,
    /// Indices into [`FlowGraph::channels`].
    pub channels: Vec<usize>,
    /// Every channel of the pair is heuristic for this producer and consumer: the broker is not
    /// known, or one of their sites is linked by a decorator or pattern match.
    pub dashed: bool,
}

fn is_exact(c: &&'static str) -> bool {
    *c == "exact"
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Absent keys are the default (`exact`, none, zero, false, empty): the page stays small.
#[derive(Debug, Serialize)]
pub struct Step {
    pub kind: &'static str,
    pub name: String,
    pub at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub svc: Option<usize>,
    #[serde(skip_serializing_if = "is_exact")]
    pub conf: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Next {
    pub topic: String,
    /// `followed`, `none`, `depth`, `again`, `hop_limit`.
    pub out: &'static str,
    #[serde(skip_serializing_if = "is_zero")]
    pub n: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub more: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct Hop {
    pub id: String,
    pub level: usize,
    #[serde(skip_serializing_if = "is_exact")]
    pub chain_conf: &'static str,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub fallback: bool,
    pub steps: Vec<Step>,
    #[serde(skip_serializing_if = "is_zero")]
    pub steps_more: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub next: Vec<Next>,
    /// `chain_end`, `origin`, `call_depth` or none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct Chain {
    pub channel: usize,
    pub hops: Vec<Hop>,
    #[serde(skip_serializing_if = "is_zero")]
    pub hops_more: usize,
    pub published_by: Vec<String>,
    #[serde(skip_serializing_if = "is_zero")]
    pub published_by_more: usize,
    /// Every bound the engine hit, in words.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    /// Services and channels the chain crosses (for highlighting).
    pub services: Vec<usize>,
    pub channels: Vec<usize>,
}

/// The whole view: what the HTML embeds and the Mermaid map is printed from.
#[derive(Debug, Serialize)]
pub struct FlowGraph {
    pub workspace: String,
    /// `root` or `package`.
    pub grouping: &'static str,
    pub services: Vec<Service>,
    pub channels: Vec<ChannelRow>,
    pub edges: Vec<Edge>,
    /// Channels whose producer and consumer sit in the same service: the diagonal of the matrix
    /// (`from == to`), never drawn as an edge of the map.
    pub internal: Vec<Edge>,
    /// Per service: distinct channels it publishes onto (a consumer in a drawn service) and
    /// distinct channels it consumes from (a producer in a drawn service), for the matrix.
    pub row_totals: Vec<usize>,
    pub col_totals: Vec<usize>,
    pub chains: Vec<Chain>,
    /// Services without any event channel, bounded list.
    pub idle: Vec<String>,
    pub idle_more: usize,
    /// Every cap or bound that left something out, in words (never empty text).
    pub notices: Vec<String>,
}

fn clip(s: &str) -> String {
    if s.chars().count() <= NAME_CHARS {
        return s.to_string();
    }
    let mut out: String = s.chars().take(NAME_CHARS).collect();
    out.push_str("...");
    out
}

fn weaker(a: EdgeConfidence, b: EdgeConfidence) -> EdgeConfidence {
    let rank = |c| match c {
        EdgeConfidence::Exact => 0,
        EdgeConfidence::Heuristic => 1,
        EdgeConfidence::Ambiguous => 2,
    };
    if rank(a) >= rank(b) {
        a
    } else {
        b
    }
}

fn conf_word(c: EdgeConfidence) -> &'static str {
    match c {
        EdgeConfidence::Exact => "exact",
        EdgeConfidence::Heuristic => "heuristic",
        EdgeConfidence::Ambiguous => "ambiguous",
    }
}

/// Whether `raw` holds a value that must never be printed: a connection string.
fn is_secret_value(raw: &str) -> bool {
    raw.contains("://") || raw.trim_start().to_ascii_lowercase().starts_with("bearer")
}

/// Text safe to print on one line: control characters become spaces.
fn one_line(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// The name of a service (a root directory, a package) or of the workspace, as the user wrote it:
/// spaces, parentheses and non-ASCII letters are part of a name, not a sign of a secret, so the
/// shared topic gate (which refuses them) is not used here. What is kept is a check for a value
/// that looks like a secret (a connection string, a bearer token, a `${KEY:default}` default, an
/// opaque token): those print as the redaction marker. The result is plain text; the page and
/// the Mermaid map escape it when they draw it.
fn shown_service(raw: &str) -> String {
    let masked = mesh_core::config_values::mask_placeholder_defaults(raw);
    if is_secret_value(&masked) {
        return REDACTED.to_string();
    }
    let probe: String = masked
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    if shown_key(&probe) == REDACTED {
        return REDACTED.to_string();
    }
    clip(&one_line(&masked))
}

/// A topic key to print. The shared gate (`shown_topic`) keeps judging credential-shaped names
/// and values (`api_key_*`, `${DB_PASSWORD:...}`, tokens), but it refuses a space, a parenthesis
/// or a non-ASCII letter, which a topic name may hold: those characters are put aside before the
/// gate looks (so the gate still sees the shape of the name) and the real key is printed when
/// the gate accepts it.
pub(crate) fn shown_topic_text(key: &str) -> String {
    if is_secret_value(key) {
        return REDACTED.to_string();
    }
    let probe: String = key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric()
                || matches!(c, '.' | '_' | '-' | ':' | '/' | '$' | '{' | '}')
            {
                c
            } else {
                '-'
            }
        })
        .collect();
    let gated = shown_topic(&probe);
    if gated == REDACTED {
        return gated;
    }
    // A placeholder keeps the gate's text: its default value is dropped there.
    if key.contains("${") {
        return gated;
    }
    clip(&one_line(key).replace('`', "'"))
}

/// A channel label (`kafka:orders`, `orders`) through the topic gate: the broker qualifier is
/// kept, the key is judged alone.
fn shown_label(label: &str) -> String {
    match split_qualified_topic_key(label) {
        Some((b, key)) => clip(&format!("{}:{}", b.slug(), shown_topic_text(key))),
        None => shown_topic_text(label),
    }
}

fn is_unresolved_key(key: &str) -> bool {
    key.contains("${") || mesh_core::is_subject_pattern(key)
}

/// Service naming rule of `topology`: the root when the nodes span several, else the package.
struct Grouping<'a> {
    repo_names: &'a [String],
    by_root: bool,
}

impl<'a> Grouping<'a> {
    fn new(graph: &ContractGraph, repo_names: &'a [String]) -> Self {
        let is_hub = |n: &ContractNode| n.repo_id == RepoId::MAX;
        let mut first: Option<RepoId> = None;
        let by_root = graph
            .all_nodes()
            .filter(|n| !is_hub(n) && (n.repo_id as usize) < repo_names.len())
            .any(|n| *first.get_or_insert(n.repo_id) != n.repo_id);
        Self {
            repo_names,
            by_root,
        }
    }

    /// The raw name of the service of `n` (the identity of a service; never printed as is).
    fn name_of(&self, n: &ContractNode) -> String {
        if self.by_root {
            self.repo_names
                .get(n.repo_id as usize)
                .map(String::as_str)
                .unwrap_or_else(|| n.package.as_str())
                .to_string()
        } else if n.package.is_empty() {
            "shared".to_string()
        } else {
            n.package.to_string()
        }
    }
}

/// Class rank for the channel list: linked first.
fn class_rank(class: &str) -> u8 {
    match class {
        "linked" => 0,
        "internal" => 1,
        "unresolved" => 2,
        "producer_only" => 3,
        _ => 4,
    }
}

fn outcome_row(topic: String, o: &FlowOutcome, more: usize, trace: &FlowTrace<'_>) -> Next {
    let (out, n, ids) = match o {
        FlowOutcome::Followed(v) => (
            "followed",
            v.len(),
            v.iter()
                .filter_map(|i| trace.hops.get(*i).map(|h| h.id.clone()))
                .collect(),
        ),
        FlowOutcome::NoCounterpart => ("none", 0, Vec::new()),
        FlowOutcome::DepthLimit(k) => ("depth", *k, Vec::new()),
        FlowOutcome::AlreadyTraced => ("again", 0, Vec::new()),
        // The engine reports `HopLimit` for a topic it queued but did not expand; it is the hop
        // cap only when the trace says it hit it, else (a cycle back to an event already on the
        // chain) it is worded neutrally.
        FlowOutcome::HopLimit if trace.capped => ("hop_limit", 0, Vec::new()),
        FlowOutcome::HopLimit => ("stopped", 0, Vec::new()),
    };
    Next {
        topic,
        out,
        n,
        more,
        ids,
    }
}

fn site_text(s: &mesh_core::FlowSite, roots: &[PathBuf]) -> String {
    let line = u32::try_from(s.line).unwrap_or(u32::MAX);
    format!(
        "{} ({})",
        shown_name(&s.name),
        file_line(&s.file, s.repo_id, line, roots)
    )
}

fn limit_note(l: &FlowLimit, roots: &[PathBuf]) -> String {
    match l {
        FlowLimit::CallDepth(s) => format!(
            "call depth reached at {}: calls past it are not followed",
            site_text(s, roots)
        ),
        FlowLimit::FanOut(s, followed, left) => format!(
            "fan-out reached at {}: {followed} followed, {left} left out",
            site_text(s, roots)
        ),
    }
}

struct Builder<'a, 'g> {
    graph: &'g ContractGraph,
    roots: &'a [PathBuf],
    grouping: Grouping<'a>,
    svc_index: HashMap<String, usize>,
}

impl<'g> Builder<'_, 'g> {
    fn svc(&self, n: &ContractNode) -> Option<usize> {
        self.svc_index.get(&self.grouping.name_of(n)).copied()
    }

    /// An engine channel label for display: the broker qualifier is always there when the broker
    /// is known (the engine names a hub `orders` when only one broker uses the name).
    fn qualified(&self, label: &str) -> String {
        if split_qualified_topic_key(label).is_some() {
            return shown_label(label);
        }
        match self.graph.hub_label_broker(label) {
            Some(b) => clip(&format!("{}:{}", b.slug(), shown_topic_text(label))),
            None => shown_label(label),
        }
    }

    fn chain(
        &self,
        channel_idx: usize,
        ch: &Channel<'g>,
        hide: &dyn Fn(&ContractNode) -> bool,
        label_to_channel: &HashMap<String, usize>,
    ) -> Chain {
        let trace = self.graph.trace_flow(
            FlowEntry::Topic(ch.target()),
            FlowDirection::Forward,
            FlowBounds::default(),
            hide,
        );
        let mut services: BTreeSet<usize> = BTreeSet::new();
        let mut channels: BTreeSet<usize> = BTreeSet::new();
        for p in &ch.producers {
            services.extend(self.svc(p.node));
        }
        channels.insert(channel_idx);
        let hops: Vec<Hop> = trace
            .hops
            .iter()
            .take(MAX_HOPS)
            .map(|h| {
                let steps: Vec<Step> = h
                    .steps
                    .iter()
                    .take(MAX_STEPS)
                    .map(|s| {
                        let svc = self.svc(s.node);
                        services.extend(svc);
                        let line = u32::try_from(s.node.line_start).unwrap_or(u32::MAX);
                        let kind = match s.kind {
                            FlowStepKind::Consume => "consume",
                            FlowStepKind::Route => "route",
                            FlowStepKind::Handler => "handler",
                            FlowStepKind::Cron => "cron",
                            FlowStepKind::Call => "call",
                            FlowStepKind::Produce => "produce",
                        };
                        Step {
                            kind,
                            name: clip(&shown_name(&s.node.name)),
                            at: file_line(&s.node.file_path, s.node.repo_id, line, self.roots),
                            svc,
                            conf: conf_word(s.confidence),
                            topic: s.topic.as_deref().map(|t| self.qualified(t)),
                            via: s.via.as_deref().map(|v| clip(&shown_name(v))),
                            call_at: s.call_file.zip(s.call_line).map(|(f, l)| {
                                file_line(
                                    f,
                                    s.node.repo_id,
                                    u32::try_from(l).unwrap_or(u32::MAX),
                                    self.roots,
                                )
                            }),
                        }
                    })
                    .collect();
                for n in &h.next {
                    if let Some(i) = label_to_channel.get(n.topic.as_str()) {
                        channels.insert(*i);
                    }
                }
                Hop {
                    id: h.id.clone(),
                    level: h.level,
                    chain_conf: conf_word(h.chain_confidence),
                    fallback: h.fallback,
                    steps,
                    steps_more: h.steps.len().saturating_sub(MAX_STEPS),
                    next: h
                        .next
                        .iter()
                        .map(|n| outcome_row(self.qualified(&n.topic), &n.outcome, n.more, &trace))
                        .collect(),
                    end: h.end.map(|e| match e {
                        FlowEnd::ChainEnd => "chain_end",
                        FlowEnd::Origin => "origin",
                        FlowEnd::CallDepthLimit => "call_depth",
                    }),
                }
            })
            .collect();
        let mut notes: Vec<String> = trace
            .limits
            .iter()
            .map(|l| limit_note(l, self.roots))
            .collect();
        if trace.capped {
            notes.push(format!(
                "the engine stopped at {MAX_FLOW_HOPS} hops: the chain is incomplete"
            ));
        }
        if trace.hidden > 0 {
            notes.push(format!("{} test site(s) left out", trace.hidden));
        }
        if trace.entries_more > 0 {
            notes.push(format!(
                "{} entry site(s) left out past the fan-out bound",
                trace.entries_more
            ));
        }
        if !trace.unexpanded.is_empty() {
            notes.push(format!(
                "{} entry site(s) past the event depth are not expanded",
                trace.unexpanded.len()
            ));
        }
        let named = ch.producers.len().min(MAX_PRODUCER_SITES);
        Chain {
            channel: channel_idx,
            hops_more: trace.hops.len().saturating_sub(MAX_HOPS),
            hops,
            published_by: ch.producers[..named]
                .iter()
                .map(|p| {
                    let line = u32::try_from(p.node.line_start).unwrap_or(u32::MAX);
                    format!(
                        "{} ({})",
                        clip(&shown_name(&p.node.name)),
                        file_line(&p.node.file_path, p.node.repo_id, line, self.roots)
                    )
                })
                .collect(),
            published_by_more: ch.producers.len() - named,
            notes,
            services: services.into_iter().collect(),
            channels: channels.into_iter().collect(),
        }
    }
}

impl FlowGraph {
    /// Builds the view. `roots` are the workspace roots (indexed by `RepoId`) used to show paths
    /// relative to their root and to judge test files.
    pub fn build(
        graph: &ContractGraph,
        workspace: &str,
        repo_names: &[String],
        roots: &[PathBuf],
    ) -> FlowGraph {
        let hide = |n: &ContractNode| mesh_core::is_test_node(n, roots);
        let grouping = Grouping::new(graph, repo_names);
        let by_root = grouping.by_root;
        let all = graph.event_channels(&hide);

        // Services: every one named by a site of a channel (keyed by raw name), plus the others
        // (idle). Channel classes are decided on this full set; the cap below only cuts.
        let mut with_channels: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        for ch in &all {
            for p in &ch.producers {
                with_channels.entry(grouping.name_of(p.node)).or_default().0 += 1;
            }
            for c in &ch.consumers {
                with_channels.entry(grouping.name_of(c.node)).or_default().1 += 1;
            }
        }
        let mut idle_all: BTreeSet<String> = BTreeSet::new();
        if by_root {
            idle_all.extend(repo_names.iter().cloned());
        } else {
            idle_all.extend(
                graph
                    .all_nodes()
                    .filter(|n| n.repo_id != RepoId::MAX)
                    .map(|n| grouping.name_of(n)),
            );
        }
        for name in with_channels.keys() {
            idle_all.remove(name);
        }
        let mut notices: Vec<String> = Vec::new();

        let full: Vec<(&String, &(usize, usize))> = with_channels.iter().collect();
        let svc_index: HashMap<String, usize> = full
            .iter()
            .enumerate()
            .map(|(i, (name, _))| ((*name).clone(), i))
            .collect();
        // Busiest services first when over the cap; kept ones stay in name order.
        let mut kept = vec![true; full.len()];
        if full.len() > MAX_SERVICES {
            let mut order: Vec<usize> = (0..full.len()).collect();
            order.sort_by(|&a, &b| {
                let load = |i: usize| full[i].1 .0 + full[i].1 .1;
                load(b).cmp(&load(a)).then(a.cmp(&b))
            });
            for &i in &order[MAX_SERVICES..] {
                kept[i] = false;
            }
        }
        let mut remap: Vec<Option<usize>> = vec![None; full.len()];
        let mut next_index = 0;
        for (i, k) in kept.iter().enumerate() {
            if *k {
                remap[i] = Some(next_index);
                next_index += 1;
            }
        }
        let services: Vec<Service> = full
            .iter()
            .enumerate()
            .filter(|(i, _)| kept[*i])
            .map(|(_, (name, (p, c)))| Service {
                name: shown_service(name),
                producers: *p,
                consumers: *c,
            })
            .collect();
        let builder = Builder {
            graph,
            roots,
            grouping,
            svc_index,
        };

        // Channels with their class (on the full service set), linked ones first.
        struct Row<'g> {
            ch: &'g Channel<'g>,
            /// Full service indices.
            producers: Vec<usize>,
            consumers: Vec<usize>,
            class: &'static str,
            /// Weakest link of the sites of each service, per side.
            pconf: BTreeMap<usize, EdgeConfidence>,
            cconf: BTreeMap<usize, EdgeConfidence>,
        }
        let side = |sites: &[mesh_core::ChannelSite<'_>]| -> BTreeMap<usize, EdgeConfidence> {
            let mut m: BTreeMap<usize, EdgeConfidence> = BTreeMap::new();
            for site in sites {
                if let Some(i) = builder.svc(site.node) {
                    let e = m.entry(i).or_insert(EdgeConfidence::Exact);
                    *e = weaker(*e, site.confidence);
                }
            }
            m
        };
        let mut rows: Vec<Row> = all
            .iter()
            .filter(|c| !(c.producers.is_empty() && c.consumers.is_empty()))
            .map(|ch| {
                let pconf = side(&ch.producers);
                let cconf = side(&ch.consumers);
                let producers: Vec<usize> = pconf.keys().copied().collect();
                let consumers: Vec<usize> = cconf.keys().copied().collect();
                let cross = producers.iter().any(|p| consumers.iter().any(|c| c != p));
                let class = if is_unresolved_key(ch.key) {
                    "unresolved"
                } else if cross {
                    "linked"
                } else if !producers.is_empty() && !consumers.is_empty() {
                    "internal"
                } else if consumers.is_empty() {
                    "producer_only"
                } else {
                    "consumer_only"
                };
                Row {
                    ch,
                    producers,
                    consumers,
                    class,
                    pconf,
                    cconf,
                }
            })
            .collect();
        rows.sort_by(|a, b| {
            class_rank(a.class)
                .cmp(&class_rank(b.class))
                .then_with(|| a.ch.label().cmp(b.ch.label()))
        });
        let dropped_services = full.len() - services.len();
        if dropped_services > 0 {
            let before = rows.len();
            rows.retain(|r| {
                r.producers
                    .iter()
                    .chain(&r.consumers)
                    .any(|i| remap[*i].is_some())
            });
            notices.push(format!(
                "{dropped_services} more service(s) with event channels are not drawn (cap {MAX_SERVICES}): {} channel(s) that only they touch are not listed; the other channels keep only their drawn side",
                before - rows.len()
            ));
        }
        if rows.len() > MAX_CHANNELS {
            let mut left: BTreeMap<&str, usize> = BTreeMap::new();
            for r in &rows[MAX_CHANNELS..] {
                *left.entry(r.class).or_default() += 1;
            }
            let parts: Vec<String> = left.iter().map(|(k, v)| format!("{v} {k}")).collect();
            notices.push(format!(
                "{} more channel(s) are not listed (cap {MAX_CHANNELS}): {}",
                rows.len() - MAX_CHANNELS,
                parts.join(", ")
            ));
            rows.truncate(MAX_CHANNELS);
        }
        let label_to_channel: HashMap<String, usize> = rows
            .iter()
            .enumerate()
            .map(|(i, r)| (r.ch.label().to_string(), i))
            .collect();

        let mut chains: Vec<Chain> = Vec::new();
        let mut chain_cut = 0usize;
        let mut consumer_only_no_chain = 0usize;
        let mut channels: Vec<ChannelRow> = Vec::with_capacity(rows.len());
        for (i, r) in rows.iter().enumerate() {
            // A chain is a flow between two ends: the channel has a consumer and a producer.
            let wants_chain = matches!(r.class, "linked" | "internal");
            let chain = if wants_chain && chains.len() < MAX_CHAINS {
                let mut c = builder.chain(i, r.ch, &hide, &label_to_channel);
                c.services = c.services.iter().filter_map(|s| remap[*s]).collect();
                for step in c.hops.iter_mut().flat_map(|h| h.steps.iter_mut()) {
                    step.svc = step.svc.and_then(|s| remap[s]);
                }
                chains.push(c);
                Some(chains.len() - 1)
            } else {
                chain_cut += usize::from(wants_chain);
                consumer_only_no_chain += usize::from(r.class == "consumer_only");
                None
            };
            channels.push(ChannelRow {
                label: builder.qualified(r.ch.label()),
                broker: r.ch.broker.map(Broker::slug).unwrap_or("").to_string(),
                conf: conf_word(r.ch.confidence()),
                class: r.class,
                producers: r.producers.iter().filter_map(|s| remap[*s]).collect(),
                consumers: r.consumers.iter().filter_map(|s| remap[*s]).collect(),
                producer_sites: r.ch.producers.len(),
                consumer_sites: r.ch.consumers.len(),
                chain,
            });
        }
        if consumer_only_no_chain > 0 {
            notices.push(format!(
                "{consumer_only_no_chain} channel(s) are consumed but no producer is statically resolved: their chains are not in this page, run `trace_flow` on them"
            ));
        }
        if chain_cut > 0 {
            notices.push(format!(
                "{chain_cut} channel(s) have no chain in this page (cap {MAX_CHAINS} chains): run `trace_flow` on them"
            ));
        }

        // One cell per ordered pair of services, styled by the confidence of that pair: the
        // channel's broker known (else heuristic) and the weakest link of the producer's and
        // the consumer's own sites.
        let mut by_pair: BTreeMap<(usize, usize), Vec<(usize, bool)>> = BTreeMap::new();
        for (i, r) in rows.iter().enumerate() {
            if r.class == "unresolved" {
                continue;
            }
            let base = if r.ch.broker.is_some() {
                EdgeConfidence::Exact
            } else {
                EdgeConfidence::Heuristic
            };
            for p in &r.producers {
                for c in &r.consumers {
                    let pair = weaker(base, weaker(r.pconf[p], r.cconf[c]));
                    by_pair
                        .entry((*p, *c))
                        .or_default()
                        .push((i, pair == EdgeConfidence::Exact));
                }
            }
        }
        let mut edges: Vec<Edge> = Vec::new();
        let mut internal: Vec<Edge> = Vec::new();
        let mut edges_cut = 0usize;
        let mut row_sets: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); services.len()];
        let mut col_sets: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); services.len()];
        for ((p, c), entries) in by_pair {
            let (Some(from), Some(to)) = (remap[p], remap[c]) else {
                edges_cut += usize::from(p != c);
                continue;
            };
            let cell = Edge {
                from,
                to,
                dashed: entries.iter().all(|(_, exact)| !exact),
                channels: entries.iter().map(|(i, _)| *i).collect(),
            };
            row_sets[from].extend(cell.channels.iter().copied());
            col_sets[to].extend(cell.channels.iter().copied());
            if from == to {
                internal.push(cell);
            } else {
                edges.push(cell);
            }
        }
        if edges_cut > 0 {
            notices.push(format!(
                "{edges_cut} edge(s) to or from the services over the cap are not drawn"
            ));
        }
        let unresolved = channels.iter().filter(|c| c.class == "unresolved").count();
        if unresolved > 0 {
            notices.push(format!(
                "{unresolved} channel(s) are named by a placeholder or a wildcard: not statically resolved, listed but never drawn as an edge"
            ));
        }
        let hidden: usize = all.iter().map(|c| c.hidden).sum();
        if hidden > 0 {
            notices.push(format!("{hidden} test-file site(s) left out"));
        }
        let idle_more = idle_all.len().saturating_sub(MAX_IDLE_NAMES);
        FlowGraph {
            workspace: shown_service(workspace),
            grouping: if by_root { "root" } else { "package" },
            services,
            channels,
            edges,
            internal,
            row_totals: row_sets.iter().map(BTreeSet::len).collect(),
            col_totals: col_sets.iter().map(BTreeSet::len).collect(),
            chains,
            idle: idle_all
                .iter()
                .take(MAX_IDLE_NAMES)
                .map(|n| shown_service(n))
                .collect(),
            idle_more,
            notices,
        }
    }

    /// The service map as a Mermaid flowchart: solid edge = exact, dashed = heuristic.
    pub fn to_mermaid(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "%% MeshMCP service map: {} ({} services, {} edges, grouping by {})\n",
            one_line(&self.workspace),
            self.services.len(),
            self.edges.len(),
            self.grouping
        ));
        out.push_str("flowchart LR\n");
        for (i, s) in self.services.iter().enumerate() {
            out.push_str(&format!("  s{i}[\"{}\"]\n", mermaid_escape(&s.name)));
        }
        for e in &self.edges {
            let label = match e.channels.as_slice() {
                [one] => self.channels[*one].label.clone(),
                many => format!("{} channels", many.len()),
            };
            let arrow = if e.dashed { "-.->" } else { "-->" };
            out.push_str(&format!(
                "  s{} {arrow}|\"{}\"| s{}\n",
                e.from,
                mermaid_escape(&label),
                e.to
            ));
        }
        for n in &self.notices {
            out.push_str(&format!("%% {}\n", one_line(n)));
        }
        if self.idle_more > 0 || !self.idle.is_empty() {
            out.push_str(&format!(
                "%% {} service(s) without an event channel not drawn\n",
                self.idle.len() + self.idle_more
            ));
        }
        out
    }

    /// The self-contained page: the data as one escaped JSON block, the layout and the drawing in
    /// the inline script.
    pub fn to_html(&self) -> String {
        let json = serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string());
        let data = crate::graph::script_safe_json(json);
        let title = format!("MeshMCP flow graph: {}", html_text(&self.workspace));
        // Split on the two placeholders once: text inserted for one can never be read as the other.
        let (head, rest) = PAGE.split_once("__TITLE__").unwrap_or((PAGE, ""));
        let (mid, tail) = rest.split_once("__DATA__").unwrap_or((rest, ""));
        format!("{head}{title}{mid}{data}{tail}")
    }
}

fn html_text(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

const PAGE: &str = include_str!("flow_graph.html");

#[cfg(test)]
mod tests {
    use super::*;

    fn empty(workspace: &str) -> FlowGraph {
        FlowGraph {
            workspace: workspace.to_string(),
            grouping: "root",
            services: vec![Service {
                name: "</script><img src=x onerror=alert(1)>".to_string(),
                producers: 1,
                consumers: 0,
            }],
            channels: Vec::new(),
            edges: Vec::new(),
            internal: Vec::new(),
            row_totals: vec![0],
            col_totals: vec![0],
            chains: Vec::new(),
            idle: Vec::new(),
            idle_more: 0,
            notices: Vec::new(),
        }
    }

    #[test]
    fn a_name_cannot_close_the_data_block_or_open_markup() {
        let html = empty("a</title><b>").to_html();
        assert_eq!(
            html.matches("</script>").count(),
            2,
            "only the two real ones"
        );
        assert!(!html.contains("<img"), "name leaked as markup");
        assert!(html.contains("<title>MeshMCP flow graph: a&lt;/title&gt;&lt;b&gt;</title>"));
        assert!(html.contains("\\u003c/script\\u003e\\u003cimg"));
    }

    #[test]
    fn a_name_cannot_forge_a_placeholder_of_the_page() {
        let html = empty("__DATA__").to_html();
        // Once in the title, once as the workspace string of the data block: never expanded.
        assert_eq!(html.matches("__DATA__").count(), 2);
        assert!(html.contains("id=\"data\">{\"workspace\":\"__DATA__\",\"grouping\""));
        assert!(!html.contains("__TITLE__"));
    }

    #[test]
    fn a_mermaid_label_cannot_break_out() {
        let m = empty("w").to_mermaid();
        assert!(
            m.contains("s0[\"#60;/script#62;#60;img src=x onerror=alert#40;1#41;#62;\"]"),
            "{m}"
        );
    }

    #[test]
    fn a_secret_shaped_channel_key_is_redacted_but_the_broker_is_kept() {
        let key = format!("api_key_{}", "zq7731");
        assert_eq!(
            shown_label(&format!("kafka:{key}")),
            format!("kafka:{}", crate::anomalies::REDACTED)
        );
        assert_eq!(shown_label("kafka:orders.created"), "kafka:orders.created");
        assert_eq!(shown_label("password-reset-jobs"), "password-reset-jobs");
    }

    #[test]
    fn a_service_name_is_shown_as_written_unless_it_is_a_secret_value() {
        assert_eq!(shown_service("svc a"), "svc a");
        assert_eq!(shown_service("pay(v2)"), "pay(v2)");
        assert_eq!(shown_service("caf\u{e9}"), "caf\u{e9}");
        // A credential WORD in a directory name is a name (the topic gate would refuse it).
        assert_eq!(shown_service("token-service"), "token-service");
        let conn = format!("postgres://{}:{}@h/db", "u", "pw");
        assert_eq!(shown_service(&conn), REDACTED);
        assert_eq!(shown_service("a\nb"), "a b");
    }

    #[test]
    fn a_topic_keeps_spaces_and_accents_but_not_credential_shapes() {
        assert_eq!(
            shown_topic_text("commande \u{e9}t\u{e9} (v2)"),
            "commande \u{e9}t\u{e9} (v2)"
        );
        assert_eq!(shown_topic_text(&format!("api_key_{}", "zq7731")), REDACTED);
        assert_eq!(shown_topic_text("a`b"), "a'b");
    }

    #[test]
    fn a_long_name_is_clipped_with_a_visible_mark() {
        let long = "x".repeat(300);
        let c = clip(&long);
        assert_eq!(c.chars().count(), NAME_CHARS + 3);
        assert!(c.ends_with("..."));
    }
}
