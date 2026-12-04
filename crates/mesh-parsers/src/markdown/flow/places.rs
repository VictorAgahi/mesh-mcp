//! The places view of a `trace_flow` answer: every distinct place the hops go through, once.
//!
//! A deep trace repeats the same callers and entries hop after hop. This view lists each place a
//! single time, grouped by role (entries, publishers, intermediate calls, topics), with the hops
//! it appears in, so the hops are only read for the places worth checking. It is a rendering of
//! the hops: nothing is walked again, and the bounds and notes of the hop view are kept.

use super::{FlowFiles, MarkdownFormatter, FLOW_PAGE_BYTES};
use mesh_core::routes::HttpPrefixes;
use mesh_core::{
    EdgeConfidence, FlowDirection, FlowEnd, FlowOutcome, FlowStep, FlowStepKind, FlowTrace,
    MarkRole,
};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;

/// Hop ids written per place before `+N more`.
const HOPS_SHOWN: usize = 5;

/// A step place, or a topic the hops lead to.
enum Subject<'g> {
    Step(Box<FlowStep<'g>>),
    Topic(String),
}

struct Place<'g> {
    role: usize,
    subject: Subject<'g>,
    /// Indexes into `trace.hops`, ascending.
    hops: Vec<usize>,
    chain_end: bool,
    depth_cut: bool,
    guess: bool,
    /// For a topic: what followed it (see [`Place::outcome_text`]); `more` is the fan_out left-over.
    outcomes: BTreeSet<u8>,
    more: usize,
    /// Wildcard topics covering a topic that has no counterpart of its own (outcome 5).
    covered_by: BTreeSet<String>,
    /// Most counterparts a hop left unexpanded at the event_depth bound.
    depth_cut_n: usize,
    /// `declared: <reason>` of every occurrence reached through a config-declared dispatch rule,
    /// whichever occurrence is the weakest one shown.
    declared: BTreeSet<String>,
}

impl<'g> Place<'g> {
    fn new(role: usize, subject: Subject<'g>) -> Self {
        Self {
            role,
            subject,
            hops: Vec::new(),
            chain_end: false,
            depth_cut: false,
            guess: false,
            outcomes: BTreeSet::new(),
            more: 0,
            covered_by: BTreeSet::new(),
            depth_cut_n: 0,
            declared: BTreeSet::new(),
        }
    }

    fn seen_in(&mut self, hop: usize) {
        if self.hops.last() != Some(&hop) {
            self.hops.push(hop);
        }
    }
}

impl MarkdownFormatter {
    /// Group of a step: 0 entry (chain start), 1 publisher, 2 intermediate call.
    fn place_role(step: &FlowStep) -> usize {
        match step.kind {
            FlowStepKind::Consume
            | FlowStepKind::Route
            | FlowStepKind::Handler
            | FlowStepKind::Cron => 0,
            FlowStepKind::Produce => 1,
            FlowStepKind::Call if step.mark.is_some_and(|m| m.role == MarkRole::Entry) => 0,
            FlowStepKind::Call => 2,
        }
    }

    /// The distinct places of a trace in order of first appearance (so the order is the hops').
    fn flow_places<'g>(trace: &FlowTrace<'g>) -> Vec<Place<'g>> {
        let mut places: Vec<Place<'g>> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        for (i, hop) in trace.hops.iter().enumerate() {
            for (k, step) in hop.steps.iter().enumerate() {
                let role = Self::place_role(step);
                let key = format!(
                    "{role}|{:?}|{}|{}",
                    step.kind,
                    step.node.id,
                    step.topic.as_deref().unwrap_or_default()
                );
                let at = *index.entry(key).or_insert_with(|| {
                    places.push(Place::new(role, Subject::Step(Box::new(step.clone()))));
                    places.len() - 1
                });
                let place = &mut places[at];
                // The weakest of the occurrences is the one shown.
                if let Subject::Step(shown) = &mut place.subject {
                    if Self::flow_rank(step.confidence) > Self::flow_rank(shown.confidence) {
                        **shown = step.clone();
                    }
                }
                place.seen_in(i);
                if let Some(label) = Self::declared_label(step) {
                    place.declared.insert(label);
                }
                place.guess |= hop.fallback;
                if k + 1 == hop.steps.len() {
                    place.chain_end |= hop.end == Some(FlowEnd::ChainEnd);
                    place.depth_cut |= hop.end == Some(FlowEnd::CallDepthLimit);
                }
            }
            for nx in &hop.next {
                let at = *index.entry(format!("t|{}", nx.topic)).or_insert_with(|| {
                    places.push(Place::new(3, Subject::Topic(nx.topic.to_string())));
                    places.len() - 1
                });
                let place = &mut places[at];
                place.seen_in(i);
                place.more += nx.more;
                place.outcomes.insert(match nx.outcome {
                    FlowOutcome::Followed(_) => 0,
                    FlowOutcome::NoCounterpart => match Self::flow_covering(hop, nx) {
                        Some(w) => {
                            place.covered_by.insert(w.topic.to_string());
                            5
                        }
                        None => 1,
                    },
                    FlowOutcome::DepthLimit(n) => {
                        place.depth_cut_n = place.depth_cut_n.max(n);
                        2
                    }
                    FlowOutcome::AlreadyTraced => 3,
                    FlowOutcome::HopLimit => 4,
                });
            }
        }
        // Stable: a group keeps the order of first appearance.
        places.sort_by_key(|p| p.role);
        places
    }

    /// ` - hops 1.2, 1.3, +4 more (first at offset 7)`; ` - hop 1.2 (offset 7)` for one.
    fn place_hops(trace: &FlowTrace, hops: &[usize]) -> String {
        let ids: Vec<&str> = hops
            .iter()
            .take(HOPS_SHOWN)
            .filter_map(|&i| trace.hops.get(i))
            .map(|h| h.id.as_str())
            .collect();
        let more = if hops.len() > HOPS_SHOWN {
            format!(", +{} more", hops.len() - HOPS_SHOWN)
        } else {
            String::new()
        };
        let first = hops.first().copied().unwrap_or(0);
        if hops.len() == 1 {
            return format!(" - hop {} (offset {first})", ids.join(", "));
        }
        format!(" - hops {}{more} (first at offset {first})", ids.join(", "))
    }

    /// What followed a topic in the hops that reach it, one phrase per kind of outcome.
    fn topic_outcomes(trace: &FlowTrace, place: &Place) -> String {
        let counterpart = if trace.direction == FlowDirection::Forward {
            "consumer"
        } else {
            "producer"
        };
        let mut parts: Vec<String> = place
            .outcomes
            .iter()
            .map(|o| match o {
                0 => "continues".to_string(),
                1 => format!("no {counterpart} statically resolved (chain end)"),
                2 => format!(
                    "**Depth limit reached**: {} {counterpart}(s) not expanded (event_depth {}{})",
                    place.depth_cut_n,
                    trace.bounds.event_depth,
                    if trace.bounds.event_depth >= mesh_core::MAX_EVENT_DEPTH {
                        ", the maximum"
                    } else {
                        ""
                    }
                ),
                5 => format!(
                    "no direct {counterpart} (covered by {})",
                    place
                        .covered_by
                        .iter()
                        .map(|t| Self::flow_topic(t))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                3 => "already traced".to_string(),
                _ => format!(
                    "not traced: the hop limit ({}) stopped the trace first",
                    mesh_core::MAX_FLOW_HOPS
                ),
            })
            .collect();
        if place.more > 0 {
            parts.push(format!(
                "+{} more {counterpart}(s) not followed (fan_out {})",
                place.more, trace.bounds.fan_out
            ));
        }
        parts.join("; ")
    }

    /// `declared: <reason>` of a step reached through a `[[engines.calls.dispatch]]` rule.
    fn declared_label(step: &FlowStep) -> Option<String> {
        let r = step.declared_reason()?;
        Some(if step.confidence == EdgeConfidence::Ambiguous {
            format!("declared: {r}, ambiguous")
        } else {
            format!("declared: {r}")
        })
    }

    /// One place as a list line.
    fn place_line(trace: &FlowTrace, place: &Place, files: &FlowFiles) -> String {
        let forward = trace.direction == FlowDirection::Forward;
        let mut text = match &place.subject {
            Subject::Topic(t) => format!(
                "{}: {}",
                Self::flow_topic(t),
                Self::topic_outcomes(trace, place)
            ),
            Subject::Step(step) if step.kind == FlowStepKind::Call => {
                // The weakest occurrence's strength (unless it is itself a declared hop), then
                // every declared reason: a declared hop is never hidden by a weaker resolved one.
                let mut labels: Vec<String> = Vec::new();
                if step.declared_reason().is_none() {
                    labels.push(Self::strength_label(step).to_string());
                }
                labels.extend(place.declared.iter().cloned());
                format!(
                    "{}{} ({}) {}",
                    Self::flow_name(&step.node.name),
                    Self::mark_text(step),
                    files.node(step.node),
                    labels
                        .iter()
                        .map(|l| format!("[{l}]"))
                        .collect::<Vec<_>>()
                        .join(" ")
                )
            }
            Subject::Step(step) => Self::flow_step_text(step, forward, files),
        };
        if place.guess {
            text.push_str("; same-file guess in some hops");
        }
        if place.chain_end {
            text.push_str("; **chain end** in some hops (no statically resolved onward step)");
        }
        if place.depth_cut {
            text.push_str("; **call depth limit** in some hops (a bound, not an end)");
        }
        text.push_str(&Self::place_hops(trace, &place.hops));
        format!("- {text}\n")
    }

    fn place_group_title(role: usize, forward: bool) -> &'static str {
        match (role, forward) {
            (0, false) => "Chain starts (consumers, routes, handlers, declared entries)",
            (0, true) => "Entry sites (consumers, routes, handlers, declared entries)",
            (1, _) => "Publishers (the publish site and the callable enclosing it)",
            (2, false) => "Intermediate callers",
            (2, true) => "Intermediate callees",
            (_, false) => "Upstream topics reached",
            (_, true) => "Downstream topics reached",
        }
    }

    /// One page of the places view, from place `offset`, as many places as fit
    /// [`FLOW_PAGE_BYTES`] (at least one). `tail` is what the caller appends to the page.
    pub(super) fn flow_places_page(
        trace: &FlowTrace,
        roots: &[PathBuf],
        prefixes: &HttpPrefixes,
        offset: usize,
        tail: usize,
    ) -> String {
        if trace.entries.is_empty() {
            return Self::flow_hops_page(trace, roots, prefixes, offset, tail).0;
        }
        let forward = trace.direction == FlowDirection::Forward;
        let dir = if forward { "forward" } else { "reverse" };
        let total = trace.hops.len();
        let target = Self::clamp_chars(&trace.target.replace('`', "'"), Self::NOTE_NAME_CHARS);
        let places = Self::flow_places(trace);
        let n = places.len();
        let later = offset > 0;
        let mut out = format!("## Flow trace for `{target}` ({dir})\n");
        if later {
            out.push_str(&format!(
                "*Page of the places view of a trace of {total} hops: the entry, bounds, notes and legend are on the first page (`offset: 0`). `view: \"hops\"` prints the hops.*\n"
            ));
        } else {
            out.push_str(&format!(
                "*Deduplicated view of {total} hops: each place is listed once, grouped by role, with the hops it appears in. For the hops themselves, repeat the call with `view: \"hops\"` (and `offset: <first at offset>` to start at a place's first hop).*\n"
            ));
            out.push_str(&Self::flow_entry_line(trace, &target));
            out.push_str("*Places are `F<n>:<line>`, the files under `Files`. A place's confidence is the weakest of its occurrences (exact / heuristic / ambiguous); a chain is as strong as its weakest hop, which only the hops show. `already traced`: the topic was first reached at another hop.*\n");
        }
        let files = FlowFiles::new(roots, prefixes);
        Self::flow_register(trace, &files);
        files.take_used();
        let notes = if offset == 0 {
            Self::flow_notes(trace, &files)
        } else {
            String::new()
        };
        let head_used = files.take_used();
        if n == 0 {
            out.push_str(&notes);
            out.push_str("\n*No places: the trace has no hop, so there is nothing to list (see the notes above for what bounded it).*\n");
            return Self::flow_with_table(out, &files, &head_used, "");
        }
        if offset >= n {
            out.push_str(&notes);
            out.push_str(&format!(
                "\n*No places at `offset: {offset}`: the view has {n} place(s); request an offset below {n}.*\n"
            ));
            return Self::flow_with_table(out, &files, &head_used, "");
        }
        let declared = |p: &Place| !p.declared.is_empty();
        let declared_footer = |k: usize| {
            format!("\n*{k} place(s) reached through config-declared dispatch (`[[engines.calls.dispatch]]`): the project's config asserts these calls, nothing in the code resolves them.*\n")
        };
        let footer_room = if places.iter().any(declared) {
            declared_footer(n).len()
        } else {
            0
        };
        const FOOTER_UPPER_BOUND: usize = 160;
        let fixed = out.len() + notes.len() + 96 + FOOTER_UPPER_BOUND + tail + footer_room;
        let mut body = String::new();
        let mut used = head_used.clone();
        let mut end = offset;
        let mut group = None;
        for (i, place) in places.iter().enumerate().skip(offset) {
            let mut block = String::new();
            if group != Some(place.role) {
                let size = places.iter().filter(|p| p.role == place.role).count();
                block.push_str(&format!(
                    "\n### {}, {size} place(s){}\n",
                    Self::place_group_title(place.role, forward),
                    if i == offset && places[..i].iter().any(|p| p.role == place.role) {
                        " (continued)"
                    } else {
                        ""
                    }
                ));
            }
            block.push_str(&Self::place_line(trace, place, &files));
            let mut next_used = used.clone();
            next_used.extend(files.take_used());
            if end > offset
                && fixed + body.len() + block.len() + files.table_len(&next_used) > FLOW_PAGE_BYTES
            {
                break;
            }
            used = next_used;
            body.push_str(&block);
            group = Some(place.role);
            end += 1;
        }
        if offset > 0 || end < n {
            out.push_str(&format!("*Showing places {}-{end} of {n}.*\n", offset + 1));
        }
        out.push_str(&notes);
        let mut foot = String::new();
        if end < n {
            foot.push_str(&format!(
                "\n*More places: repeat the same call with `offset: {end}` for the next page.*\n"
            ));
        }
        let shown = places[offset..end].iter().filter(|p| declared(p)).count();
        if shown > 0 {
            foot.push_str(&declared_footer(shown));
        }
        let body = format!("{body}{foot}");
        Self::flow_with_table(out, &files, &used, &body)
    }
}
