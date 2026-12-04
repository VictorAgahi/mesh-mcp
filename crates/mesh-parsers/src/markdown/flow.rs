//! `trace_flow` rendering (9.0 compact form).
//!
//! One page is at most [`FLOW_PAGE_BYTES`]. What keeps a long answer short, without dropping a
//! step or a bound:
//! - every file is written once, in a `Files` table (`F3 service src/a.ts`), and a place is
//!   `F3:12`; the tags are numbered over the WHOLE trace, so a tag means the same on every page;
//! - hops with the same steps (same kinds, names, topics, confidences) are one sequence: its
//!   first hop on a page prints the steps, the next ones print `= S3:` and only their places;
//! - one line per step, one line per hop of a copy, and each bound still says what it cut.
//!
//! Paging stays by hop (`offset` is a hop index); a page always holds at least one hop.
//!
//! A reverse trace of more than one page is printed as its distinct places instead (`places`
//! child module), unless the caller asks for the hops.

mod places;

use super::MarkdownFormatter;
use mesh_core::routes::HttpPrefixes;
use mesh_core::{
    ContractNode, EdgeConfidence, FlowDirection, FlowEnd, FlowHop, FlowLimit, FlowNext,
    FlowOutcome, FlowSite, FlowStep, FlowStepKind, FlowTrace, RepoId,
};
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

/// Size of one `trace_flow` page in bytes: hops, notes and the text the tool adds after the page.
pub const FLOW_PAGE_BYTES: usize = 5000;

/// How `trace_flow` prints a trace: hop by hop, or as the distinct places the hops go through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceView {
    /// Reverse: hops when the whole trace fits one page, else places. Forward: hops.
    Auto,
    Places,
    Hops,
}

/// The groups [`MarkdownFormatter::flow_groups`] found in a trace.
struct FlowGroups {
    members: Vec<Vec<usize>>,
    of_hop: Vec<Option<usize>>,
    /// For a block whose members are all `already traced`: the earlier block that lists the same
    /// publish sites (its group number). That block is referred to instead of repeated.
    same_as: Vec<Option<usize>>,
    /// Where each hop is printed, as a hop index: a member of a block is printed with the block's first.
    at: Vec<usize>,
}

/// Every file a trace names, numbered `F1..` in order of first use.
struct FlowFiles<'a> {
    roots: &'a [PathBuf],
    /// The HTTP prefix of each root: a route step is printed with it, like `analyze_impact`.
    prefixes: &'a HttpPrefixes,
    /// Table line of each file, by tag number.
    lines: RefCell<Vec<String>>,
    index: RefCell<HashMap<(RepoId, PathBuf), usize>>,
    /// Tags written since the last [`Self::take_used`].
    used: RefCell<BTreeSet<usize>>,
    /// Writes every place as `_` and registers nothing: a step's text without its places.
    blank: bool,
}

impl<'a> FlowFiles<'a> {
    fn new(roots: &'a [PathBuf], prefixes: &'a HttpPrefixes) -> Self {
        Self {
            roots,
            prefixes,
            lines: RefCell::default(),
            index: RefCell::default(),
            used: RefCell::default(),
            blank: false,
        }
    }

    fn blank(prefixes: &'a HttpPrefixes) -> Self {
        FlowFiles {
            blank: true,
            ..FlowFiles::new(&[], prefixes)
        }
    }

    /// `F3:12`: the tag of `file` (in `repo`'s root) and `line`.
    fn at(&self, repo: RepoId, file: &Path, line: usize) -> String {
        if self.blank {
            return "_".to_string();
        }
        let key = (repo, file.to_path_buf());
        let known = self.index.borrow().get(&key).copied();
        let id = match known {
            Some(id) => id,
            None => {
                let mut lines = self.lines.borrow_mut();
                let id = lines.len();
                let rel = match self
                    .roots
                    .get(repo as usize)
                    .and_then(|root| file.strip_prefix(root).ok())
                {
                    Some(rel) => MarkdownFormatter::slash_path(rel),
                    None => file.display().to_string(),
                };
                lines.push(format!(
                    "F{} {}{}\n",
                    id + 1,
                    MarkdownFormatter::root_prefix(repo, self.roots),
                    rel.replace(['`', '\n', '\r'], "'")
                ));
                self.index.borrow_mut().insert(key, id);
                id
            }
        };
        self.used.borrow_mut().insert(id);
        format!("F{}:{line}", id + 1)
    }

    fn node(&self, n: &ContractNode) -> String {
        self.at(n.repo_id, &n.file_path, n.line_start)
    }

    fn site(&self, s: &FlowSite) -> String {
        self.at(s.repo_id, &s.file, s.line)
    }

    /// The tags written since the last call.
    fn take_used(&self) -> BTreeSet<usize> {
        std::mem::take(&mut *self.used.borrow_mut())
    }

    /// Bytes of the `Files` table for `ids`.
    fn table_len(&self, ids: &BTreeSet<usize>) -> usize {
        let lines = self.lines.borrow();
        ids.iter()
            .filter_map(|&i| lines.get(i))
            .map(String::len)
            .sum()
    }

    fn table(&self, ids: &BTreeSet<usize>) -> String {
        let lines = self.lines.borrow();
        ids.iter().filter_map(|&i| lines.get(i)).cloned().collect()
    }
}

/// The sequences of a trace: hops with the same steps. Numbered from `S1` in trace order.
struct FlowSeqs {
    of_hop: Vec<Option<usize>>,
    count: Vec<usize>,
}

impl MarkdownFormatter {
    /// Renders one page of a [`FlowTrace`] (`trace_flow`): the header, the notes (first page),
    /// the `Files` table, then hops from `offset` in depth-first order, as many as fit
    /// [`FLOW_PAGE_BYTES`] (at least one, so a page always makes progress).
    ///
    /// `tail` is the length of what the caller appends to the page (gap notes, the literal-clash
    /// note): it counts in the budget, so the answer as sent stays within [`FLOW_PAGE_BYTES`].
    pub fn format_flow_trace(
        trace: &FlowTrace,
        roots: &[PathBuf],
        prefixes: &HttpPrefixes,
        offset: usize,
        tail: usize,
    ) -> String {
        Self::flow_hops_page(trace, roots, prefixes, offset, tail).0
    }

    /// [`Self::format_flow_trace`] or the places view, as `view` says. `offset` counts hops in the
    /// first, places in the second; the choice depends on the trace, never on the page asked:
    /// `fit_tail` is the `tail` of the first page, so every page of a trace chooses the same view.
    pub fn format_flow_view(
        trace: &FlowTrace,
        roots: &[PathBuf],
        prefixes: &HttpPrefixes,
        offset: usize,
        (tail, fit_tail): (usize, usize),
        view: TraceView,
    ) -> String {
        let places = match view {
            TraceView::Places => true,
            TraceView::Hops => false,
            TraceView::Auto => {
                trace.direction == FlowDirection::Reverse
                    && !trace.entries.is_empty()
                    && Self::flow_hops_page(trace, roots, prefixes, 0, fit_tail).1
                        < trace.hops.len()
            }
        };
        if places {
            Self::flow_places_page(trace, roots, prefixes, offset, tail)
        } else {
            Self::format_flow_trace(trace, roots, prefixes, offset, tail)
        }
    }

    /// The page and the index of the first hop it does not print (the number of hops when the
    /// page reaches the end).
    fn flow_hops_page(
        trace: &FlowTrace,
        roots: &[PathBuf],
        prefixes: &HttpPrefixes,
        offset: usize,
        tail: usize,
    ) -> (String, usize) {
        let forward = trace.direction == FlowDirection::Forward;
        let dir = if forward { "forward" } else { "reverse" };
        let total = trace.hops.len();
        let target = Self::flow_target(trace, prefixes);
        // A page past the first says only where it is: bounds, notes and legend are on page 1.
        let later = offset > 0 && !trace.entries.is_empty();
        let mut out = format!("## Flow trace for `{target}` ({dir})\n");
        if !later {
            out.push_str(&Self::flow_entry_line(trace, &target));
        }
        if trace.entries.is_empty() {
            out.push_str(&format!(
                "\n*No entry matched `{target}` across {} indexed workspace roots (0 matches). Pass an event or topic name, a route written `VERB /path`, or a handler as `Class.method`; a handler is found only on a resolved entry -> publish call path or by its exact declaration name.*\n",
                roots.len()
            ));
            return (out, total);
        }
        let files = FlowFiles::new(roots, prefixes);
        // Numbers every file in trace order, so a tag is the same on every page.
        Self::flow_register(trace, &files);
        files.take_used();
        let groups = Self::flow_groups(trace);
        let seqs = Self::flow_seqs(trace, &groups, prefixes);
        let has_groups = !groups.members.is_empty();
        let has_copies = seqs.count.iter().any(|&n| n > 1);
        if later {
            out.push_str(&format!(
                "*Page of a trace of {total} hops: the entry, bounds, notes and legend are on the first page (`offset: 0`). A place `F<n>:<line>` is in the `Files` of this page; `= S<n>` repeats the steps of sequence S<n> printed above.*\n"
            ));
        } else {
            out.push_str(&Self::flow_legend(
                forward,
                has_groups,
                has_copies,
                groups.same_as.iter().any(Option::is_some),
            ));
        }
        let mut head_used = BTreeSet::new();
        let mut notes = String::new();
        if offset == 0 {
            notes.push_str(&Self::flow_notes(trace, &files));
        }
        head_used.extend(files.take_used());
        if offset >= total {
            out.push_str(&notes);
            out.push_str(&format!(
                "\n*No hops at `offset: {offset}`: the trace has {total} hop(s); request an offset below {total}.*\n"
            ));
            return (Self::flow_with_table(out, &files, &head_used, ""), total);
        }
        const FOOTER_UPPER_BOUND: usize = 160;
        let declared_steps = |hops: &[FlowHop]| {
            hops.iter()
                .flat_map(|h| &h.steps)
                .filter(|s| s.declared_reason().is_some())
                .count()
        };
        let declared_footer = |n: usize| {
            format!("\n*{n} hop(s) through config-declared dispatch (`[[engines.calls.dispatch]]`): the project's config asserts these calls, nothing in the code resolves them.*\n")
        };
        let footer_room = if declared_steps(&trace.hops) > 0 {
            declared_footer(trace.hops.len()).len()
        } else {
            0
        };
        let fixed = out.len() + notes.len() + 96 + FOOTER_UPPER_BOUND + tail + footer_room;
        let mut body = String::new();
        let mut end = offset;
        let mut used = head_used.clone();
        // Sequences whose steps this page printed, groups printed on this page, and the hops of
        // this range whose group was printed on an earlier page (a group's members are separated
        // by their children, so a page can start between two of them).
        let mut over_budget = false;
        let mut defined: HashSet<usize> = HashSet::new();
        let mut printed: Vec<usize> = Vec::new();
        let mut elsewhere: Vec<(usize, usize)> = Vec::new();
        for (i, hop) in trace.hops.iter().enumerate().skip(offset) {
            let mut group_printed = None;
            let mut seq_defined = None;
            let block = match (groups.of_hop[i], seqs.of_hop[i]) {
                // A grouped hop is printed with its group: at the first member, or at the page
                // start when a page begins inside the group.
                (Some(g), _) if groups.members[g][0] == i || i == offset => {
                    group_printed = Some(g);
                    Self::flow_group(trace, &groups, g, &files)
                }
                (Some(g), _) => {
                    if !printed.contains(&g) {
                        elsewhere.push((g, i));
                    }
                    String::new()
                }
                (None, Some(s)) if seqs.count[s] > 1 && defined.contains(&s) => {
                    Self::flow_copy(trace, &groups, hop, s, &files)
                }
                (None, Some(s)) => {
                    seq_defined = (seqs.count[s] > 1).then_some(s);
                    Self::flow_hop(trace, &groups, hop, seq_defined, &files)
                }
                (None, None) => Self::flow_hop(trace, &groups, hop, None, &files),
            };
            let block_used = files.take_used();
            let mut next_used = used.clone();
            next_used.extend(block_used.iter().copied());
            // The note of hops printed in a block of an earlier page grows with this hop.
            let note_len = Self::flow_elsewhere_note(trace, &groups, &elsewhere, end + 1)
                .map_or(0, |n| n.len());
            let over = fixed + body.len() + block.len() + files.table_len(&next_used) + note_len
                > FLOW_PAGE_BYTES;
            // Never break before a member already printed with its group: no page ends inside one.
            if end > offset && !block.is_empty() && over {
                break;
            }
            // Said only of what is true: the first block of the page, bigger than a page by itself.
            over_budget |= end == offset && block.len() > FLOW_PAGE_BYTES;
            used = next_used;
            printed.extend(group_printed);
            defined.extend(seq_defined);
            body.push_str(&block);
            end += 1;
        }
        if offset > 0 || end < total {
            out.push_str(&format!(
                "*Showing hops {}-{end} of {total}.*\n",
                offset + 1
            ));
        }
        if over_budget {
            out.push_str(&format!(
                "*This block alone exceeds the page budget ({FLOW_PAGE_BYTES} B): a block is never split, so it is printed whole.*\n"
            ));
        }
        out.push_str(&notes);
        if let Some(note) = Self::flow_elsewhere_note(trace, &groups, &elsewhere, end) {
            out.push_str(&note);
        }
        let mut tail = String::new();
        if end < total {
            tail.push_str(&format!(
                "\n*More hops: repeat the same call with `offset: {end}` for the next page.*\n"
            ));
        }
        let shown = declared_steps(&trace.hops[offset..end]);
        let footer = if shown > 0 {
            declared_footer(shown)
        } else {
            String::new()
        };
        let body = format!("{body}{tail}{footer}");
        (Self::flow_with_table(out, &files, &used, &body), end)
    }

    /// The entry, bounds and hop count of the first page.
    fn flow_entry_line(trace: &FlowTrace, target: &str) -> String {
        let weakest = trace
            .hops
            .iter()
            .map(|h| h.chain_confidence)
            .max_by_key(|c| Self::flow_rank(*c))
            .map_or("none", |c| c.label());
        let total = trace.hops.len();
        let more_entries = if trace.entries_more > 0 {
            format!(" (+{} more not followed, fan_out)", trace.entries_more)
        } else {
            String::new()
        };
        let entry = if trace.entries.is_empty() {
            "no match".to_string()
        } else {
            format!(
                "{} `{target}`, {} entry site(s){more_entries}",
                trace.entry_kind,
                trace.entries.len(),
            )
        };
        format!(
            "*Entry: {entry}. Bounds (clamped): event_depth {}, call_depth {}, fan_out {}. Hops: {total}; weakest chain confidence: {weakest}.*\n",
            trace.bounds.event_depth, trace.bounds.call_depth, trace.bounds.fan_out,
        )
    }

    /// `head`, the `Files` table of `ids`, then `body`.
    fn flow_with_table(
        mut head: String,
        files: &FlowFiles,
        ids: &BTreeSet<usize>,
        body: &str,
    ) -> String {
        if !ids.is_empty() {
            head.push_str("\nFiles:\n");
            head.push_str(&files.table(ids));
        }
        head.push_str(body);
        head
    }

    fn flow_rank(c: EdgeConfidence) -> u8 {
        match c {
            EdgeConfidence::Exact => 0,
            EdgeConfidence::Heuristic => 1,
            EdgeConfidence::Ambiguous => 2,
        }
    }

    /// Numbers every file the page can name, in the order the renderer meets it.
    fn flow_register(trace: &FlowTrace, files: &FlowFiles) {
        for hop in &trace.hops {
            for step in &hop.steps {
                files.node(step.node);
                if let (Some(f), Some(l)) = (step.call_file, step.call_line) {
                    files.at(step.node.repo_id, f, l);
                }
                if let Some(c) = step.within {
                    files.node(c);
                }
            }
        }
        for n in trace
            .entries
            .iter()
            .chain(&trace.unexpanded)
            .chain(&trace.chain_end)
        {
            files.node(n);
        }
        for l in &trace.limits {
            match l {
                FlowLimit::CallDepth(s) | FlowLimit::FanOut(s, _, _) => files.site(s),
            };
        }
    }

    fn flow_legend(forward: bool, has_groups: bool, has_copies: bool, has_refs: bool) -> String {
        let mut out =
            String::from("*Places are `F<n>:<line>`, the files under `Files`. A hop runs from ");
        out.push_str(if forward {
            "an entry site (consumer, route, handler) through resolved calls (`call`: callee declaration, `at` the call site) to a publish; hop 1.2 continues hop 1 through the topic it publishes."
        } else {
            "a publish back through its callers (`called by`: caller declaration, `at` the call site) to the entry site (consumer, route, handler) that reaches it; hop 1.2 continues hop 1 through a topic its consumer listens to."
        });
        out.push_str(" Confidence per step: exact / heuristic / ambiguous; a hop is as strong as its weakest step, a chain as its weakest hop. `already traced`: the topic was first reached at another hop (cycle or join).");
        if has_copies {
            out.push_str(" `= S<n>`: the steps of sequence S<n> (same names, topics, confidences) at these places, `|` between steps (`in L`: the enclosing callable's line).");
        }
        if has_groups {
            out.push_str(" `Hop a-b` with no call path: a same-file guess, one block per ");
            out.push_str(if forward {
                "consume site listing every publish of its file."
            } else {
                "publish listing every consumer of its file."
            });
        }
        if has_refs {
            out.push_str(" A block whose sites are all `already traced` and the same as an earlier block's names that block instead of repeating them.");
        }
        out.push_str("*\n");
        out
    }

    /// Which hops of a page are not printed on it because their same-file block sits on an earlier
    /// page: their ids, the block and the `offset` that prints it. `elsewhere` holds
    /// `(group, hop index)` pairs of the page, `end` is the page's end (hops past it are not listed).
    fn flow_elsewhere_note(
        trace: &FlowTrace,
        groups: &FlowGroups,
        elsewhere: &[(usize, usize)],
        end: usize,
    ) -> Option<String> {
        const MAX_BLOCKS: usize = 8;
        let mut blocks: Vec<usize> = elsewhere.iter().map(|(g, _)| *g).collect();
        blocks.dedup();
        blocks.sort_unstable();
        blocks.dedup();
        if blocks.is_empty() {
            return None;
        }
        let mut parts: Vec<String> = Vec::new();
        for &g in blocks.iter().take(MAX_BLOCKS) {
            let ids: Vec<&str> = elsewhere
                .iter()
                .filter(|(eg, i)| *eg == g && *i < end)
                .filter_map(|(_, i)| trace.hops.get(*i).map(|h| h.id.as_str()))
                .collect();
            let (Some(&first), Some(&last)) = (groups.members[g].first(), groups.members[g].last())
            else {
                continue;
            };
            let name = |i: usize| trace.hops.get(i).map_or("?", |h| h.id.as_str());
            parts.push(format!(
                "{} in the block `Hop {}-{}` (`offset: {first}`)",
                Self::compact_ids(&ids),
                name(first),
                name(last)
            ));
        }
        if blocks.len() > MAX_BLOCKS {
            parts.push(format!("+{} more block(s)", blocks.len() - MAX_BLOCKS));
        }
        Some(format!(
            "*Hops of this range that belong to a same-file block printed on an earlier page, not repeated here: {}.*\n",
            parts.join("; ")
        ))
    }

    /// `` `name` `` with backticks neutralised and a bounded length.
    fn flow_name(name: &str) -> String {
        format!(
            "`{}`",
            Self::clamp_chars(&name.replace(['`', '\n', '\r'], "'"), Self::NOTE_NAME_CHARS)
        )
    }

    /// A topic label of a trace through the topic gate (a credential-shaped name prints as the
    /// redaction marker), then [`Self::flow_name`]. The labels themselves stay as the engine
    /// compares them.
    fn flow_topic(topic: &str) -> String {
        Self::flow_name(&crate::flow_graph::shown_label(topic))
    }

    /// The enclosing callable of a first step, as `` `Name` (F1:3)``.
    fn flow_within(step: &FlowStep, files: &FlowFiles) -> String {
        step.within
            .map(|c| format!(", in {} ({})", Self::flow_name(&c.name), files.node(c)))
            .unwrap_or_default()
    }

    /// ` [declared entry: <label>]` for a step on a callable the project's config declares.
    fn mark_text(step: &FlowStep) -> String {
        step.mark
            .map(|m| format!(" [{}]", m.text()))
            .unwrap_or_default()
    }

    /// The confidence label of a step; a declared callable is the project's claim, so an
    /// otherwise exact step prints `declared` (a weaker label stays: it says why).
    fn strength_label(step: &FlowStep) -> &'static str {
        if step.mark.is_some() && step.confidence == EdgeConfidence::Exact {
            "declared"
        } else {
            step.confidence.label()
        }
    }

    /// One step as text, without its number.
    fn flow_step_text(step: &FlowStep, forward: bool, files: &FlowFiles) -> String {
        let at = files.node(step.node);
        let topic = step
            .topic
            .as_deref()
            .map(|t| format!(" {}", Self::flow_topic(t)))
            .unwrap_or_default();
        match step.kind {
            FlowStepKind::Call => {
                let site = match (step.call_file, step.call_line) {
                    (Some(f), Some(l)) => format!(" at {}", files.at(step.node.repo_id, f, l)),
                    _ => String::new(),
                };
                // A declared hop says so and why; it is never `exact` and its rule's reason is
                // the project's, so the label is the only thing said about its strength.
                let strength = match step.declared_reason() {
                    Some(reason) if step.confidence == EdgeConfidence::Ambiguous => {
                        format!("declared: {reason}, ambiguous")
                    }
                    Some(reason) => format!("declared: {reason}"),
                    None => {
                        let via = step
                            .via
                            .as_deref()
                            .map(|v| format!("{v}, "))
                            .unwrap_or_default();
                        format!("{via}{}", Self::strength_label(step))
                    }
                };
                format!(
                    "{} {}{} ({at}){site} [{strength}]",
                    if forward { "call" } else { "called by" },
                    Self::flow_name(&step.node.name),
                    Self::mark_text(step),
                )
            }
            kind => {
                let verb = match kind {
                    FlowStepKind::Consume => "consume",
                    FlowStepKind::Produce => "produce",
                    FlowStepKind::Route => "route",
                    FlowStepKind::Cron => "cron",
                    _ => "handler",
                };
                let label = match kind {
                    FlowStepKind::Consume | FlowStepKind::Produce => topic,
                    FlowStepKind::Route => format!(
                        " {}",
                        Self::flow_name(
                            &mesh_core::routes::display_route(
                                step.node,
                                files.prefixes.text(step.node.repo_id),
                            )
                            .unwrap_or_else(|| step.node.name.to_string())
                        )
                    ),
                    _ => format!(" {}", Self::flow_name(&step.node.name)),
                };
                format!(
                    "{verb}{label}{} at {at}{} [{}]",
                    Self::mark_text(step),
                    Self::flow_within(step, files),
                    Self::strength_label(step)
                )
            }
        }
    }

    /// What follows a hop, one text per topic (`` `topic`: what ``). A run of three or more
    /// consecutive sibling hop ids is written `a-b`. `own_topic` is the topic the hop's last step
    /// publishes: the first outcome of a line that names it leaves the name out.
    fn flow_next_texts(
        trace: &FlowTrace,
        groups: &FlowGroups,
        hop: &FlowHop,
        own_topic: Option<&str>,
    ) -> Vec<String> {
        let counterpart = if trace.direction == FlowDirection::Forward {
            "consumer"
        } else {
            "producer"
        };
        hop.next
            .iter()
            .enumerate()
            .map(|(k, nx)| {
                let what = match &nx.outcome {
                    FlowOutcome::Followed(ids) => {
                        let names: Vec<&str> = ids
                            .iter()
                            .filter_map(|&i| trace.hops.get(i))
                            .map(|h| h.id.as_str())
                            .collect();
                        format!("continues in hop {}", Self::compact_ids(&names))
                    }
                    FlowOutcome::NoCounterpart => {
                        let covering = Self::flow_covering(hop, nx);
                        match covering {
                            Some(w) => format!(
                                "no direct {counterpart} (covered by {})",
                                Self::flow_topic(&w.topic)
                            ),
                            None => format!("no {counterpart} statically resolved (chain end)"),
                        }
                    }
                    FlowOutcome::DepthLimit(n) => format!(
                        "**Depth limit reached**: {n} {counterpart}(s) not expanded (event_depth {}{})",
                        trace.bounds.event_depth,
                        if trace.bounds.event_depth >= mesh_core::MAX_EVENT_DEPTH {
                            ", the maximum"
                        } else {
                            ""
                        }
                    ),
                    FlowOutcome::HopLimit => format!(
                        "not traced: the hop limit ({}) stopped the trace first",
                        mesh_core::MAX_FLOW_HOPS
                    ),
                    FlowOutcome::AlreadyTraced => Self::flow_already_traced(trace, groups, hop, &nx.topic),
                };
                let more = if nx.more > 0 {
                    format!(
                        ", +{} more {counterpart}(s) not followed (fan_out {})",
                        nx.more, trace.bounds.fan_out
                    )
                } else {
                    String::new()
                };
                if k == 0 && own_topic == Some(nx.topic.as_str()) {
                    return format!("{what}{more}");
                }
                format!("{}: {what}{more}", Self::flow_topic(&nx.topic))
            })
            .collect()
    }

    /// The wildcard of the same hop that covers a concrete subject with no counterpart of its own
    /// and has consumers (forward) or producers (reverse): its own outcome says what follows.
    fn flow_covering<'a>(hop: &'a FlowHop, nx: &FlowNext) -> Option<&'a FlowNext> {
        hop.next.iter().find(|o| {
            !matches!(o.outcome, FlowOutcome::NoCounterpart)
                && mesh_core::is_subject_pattern(&o.topic)
                && !mesh_core::is_subject_pattern(&nx.topic)
                && mesh_core::subject_matches(&o.topic.to_lowercase(), &nx.topic.to_lowercase())
        })
    }

    /// `already traced`, as the engine cut it. The engine marks a topic at the first hop that reaches
    /// it breadth-first, whatever that hop's outcome (followed, chain end, a bound), and the page
    /// lists hops depth-first: when that hop is listed after the one that was cut, it is named,
    /// never left to be searched.
    fn flow_already_traced(
        trace: &FlowTrace,
        groups: &FlowGroups,
        hop: &FlowHop,
        topic: &str,
    ) -> String {
        // The hop whose entry for the topic is not `AlreadyTraced` is the first to reach it.
        let first = |h: &FlowHop| {
            h.next
                .iter()
                .any(|n| n.topic == topic && !matches!(n.outcome, FlowOutcome::AlreadyTraced))
        };
        let me = trace.hops.iter().position(|h| std::ptr::eq(h, hop));
        let there = trace.hops.iter().position(first);
        match (me, there) {
            (Some(m), Some(t)) if groups.at[t] > groups.at[m] => format!(
                "already traced (first reached in hop {}, below)",
                trace.hops[t].id
            ),
            _ => "already traced".to_string(),
        }
    }

    /// Hop ids with each run of three or more consecutive siblings (`1.1.1`, `1.1.2`, `1.1.3`)
    /// written `1.1.1-1.1.3`.
    pub(super) fn compact_ids(ids: &[&str]) -> String {
        let key = |id: &str| -> Option<(String, u64)> {
            let (prefix, last) = id.rsplit_once('.').unwrap_or(("", id));
            Some((prefix.to_string(), last.parse().ok()?))
        };
        let mut out: Vec<String> = Vec::new();
        let mut i = 0;
        while i < ids.len() {
            let mut j = i;
            if let Some((prefix, n)) = key(ids[i]) {
                while j + 1 < ids.len()
                    && key(ids[j + 1])
                        .is_some_and(|(p, m)| p == prefix && m == n + (j + 1 - i) as u64)
                {
                    j += 1;
                }
            }
            if j >= i + 2 {
                out.push(format!("{}-{}", ids[i], ids[j]));
                i = j + 1;
            } else {
                out.push(ids[i].to_string());
                i += 1;
            }
        }
        out.join(", ")
    }

    /// The target as the page names it: the route of a route entry as the steps print it when a
    /// prefix applies to every entry site and they all spell it the same; else the target as asked
    /// (also when `fan_out` cut entries, whose spelling is unknown).
    pub(super) fn flow_target(trace: &FlowTrace, prefixes: &HttpPrefixes) -> String {
        let mut shown = BTreeSet::new();
        let mut prefixed = 0;
        if trace.entry_kind == "route" && trace.entries_more == 0 {
            for n in &trace.entries {
                let with = mesh_core::routes::display_route(n, prefixes.text(n.repo_id));
                prefixed += usize::from(with != mesh_core::routes::display_route(n, None));
                shown.extend(with);
            }
        }
        let text = match shown.iter().next() {
            Some(route) if shown.len() == 1 && prefixed == trace.entries.len() => route.clone(),
            _ => trace.target.to_string(),
        };
        Self::clamp_chars(&text.replace('`', "'"), Self::NOTE_NAME_CHARS)
    }

    /// The sequences of a trace (not the hops of a same-file block): hops whose steps, confidences,
    /// end and same-file flag are the same, whatever their places and what follows them.
    fn flow_seqs(trace: &FlowTrace, groups: &FlowGroups, prefixes: &HttpPrefixes) -> FlowSeqs {
        let blank = FlowFiles::blank(prefixes);
        let forward = trace.direction == FlowDirection::Forward;
        let mut keys: HashMap<String, usize> = HashMap::new();
        let mut count: Vec<usize> = Vec::new();
        let mut of_hop = Vec::with_capacity(trace.hops.len());
        for (i, hop) in trace.hops.iter().enumerate() {
            if groups.of_hop[i].is_some() {
                of_hop.push(None);
                continue;
            }
            // What a copy does not print: the rendered text of every step, minus its places.
            let mut key = format!("{}|{:?}", hop.fallback, hop.end);
            for st in &hop.steps {
                key.push('\u{1}');
                key.push_str(&Self::flow_step_text(st, forward, &blank));
            }
            let n = keys.len();
            let s = *keys.entry(key).or_insert(n);
            if s == count.len() {
                count.push(0);
            }
            count[s] += 1;
            of_hop.push(Some(s));
        }
        FlowSeqs { of_hop, count }
    }

    fn flow_hop_header(hop: &FlowHop) -> String {
        format!(
            "(level {}, {}; chain {})",
            hop.level,
            hop.confidence.label(),
            hop.chain_confidence.label()
        )
    }

    /// A hop with its steps. `seq` is the sequence (`S3`) a later hop of the page may repeat.
    fn flow_hop(
        trace: &FlowTrace,
        groups: &FlowGroups,
        hop: &FlowHop,
        seq: Option<usize>,
        files: &FlowFiles,
    ) -> String {
        let forward = trace.direction == FlowDirection::Forward;
        let mut out = format!(
            "\n### Hop {} {}{}{}\n",
            hop.id,
            Self::flow_hop_header(hop),
            if hop.fallback {
                " - same file, no call path (legacy rule, heuristic)"
            } else {
                ""
            },
            seq.map(|s| format!(" S{}", s + 1)).unwrap_or_default()
        );
        for (i, step) in hop.steps.iter().enumerate() {
            out.push_str(&format!(
                "{}. {}\n",
                i + 1,
                Self::flow_step_text(step, forward, files)
            ));
        }
        let raise = if forward { "publish" } else { "entry" };
        match hop.end {
            Some(FlowEnd::ChainEnd) => out.push_str(&format!(
                "-> **Chain end**: no statically resolved {raise} {} (within call_depth {}); a registry, config or template string may continue it at runtime.\n",
                if forward { "is reached from here" } else { "reaches this publish" },
                trace.bounds.call_depth
            )),
            Some(FlowEnd::Origin) => out.push_str("-> Chain starts here.\n"),
            Some(FlowEnd::CallDepthLimit) => out.push_str(&format!(
                "-> **Call depth limit reached** (call_depth {}): the call walk stopped before reaching a {raise}; this is a bound, not a chain end. Raise `call_depth` (max {}).\n",
                trace.bounds.call_depth,
                mesh_core::MAX_CALL_DEPTH
            )),
            None => {}
        }
        for text in Self::flow_next_texts(trace, groups, hop, None) {
            out.push_str(&format!("-> {text}\n"));
        }
        out
    }

    /// A hop that repeats sequence `seq` already printed on the page: its places only. Its end and
    /// what follows it are said in full (a bound is never shortened to nothing).
    fn flow_copy(
        trace: &FlowTrace,
        groups: &FlowGroups,
        hop: &FlowHop,
        seq: usize,
        files: &FlowFiles,
    ) -> String {
        let places: Vec<String> = hop
            .steps
            .iter()
            .map(|step| {
                let site = files.node(step.node);
                match step.kind {
                    FlowStepKind::Call => match (step.call_file, step.call_line) {
                        (Some(f), Some(l)) => {
                            format!("{site} at {}", files.at(step.node.repo_id, f, l))
                        }
                        _ => site,
                    },
                    _ => match step.within.map(|c| files.node(c)) {
                        Some(w) if w != site => format!("{site} (in {w})"),
                        _ => site,
                    },
                }
            })
            .collect();
        let end = match hop.end {
            Some(FlowEnd::ChainEnd) => Some("**Chain end**".to_string()),
            Some(FlowEnd::Origin) => Some("Chain starts here".to_string()),
            Some(FlowEnd::CallDepthLimit) => Some(format!(
                "**Call depth limit reached** (call_depth {})",
                trace.bounds.call_depth
            )),
            None => None,
        };
        let own = hop.steps.last().and_then(|s| s.topic.as_deref());
        let next = Self::flow_next_texts(trace, groups, hop, own);
        let tail: Vec<String> = end.into_iter().chain(next).collect();
        format!(
            "\nHop {} {} = S{}: {}{}\n",
            hop.id,
            Self::flow_hop_header(hop),
            seq + 1,
            places.join(" | "),
            if tail.is_empty() {
                String::new()
            } else {
                format!(" -> {}", tail.join("; "))
            }
        )
    }

    /// The same-file guesses of a trace (`FlowHop::fallback`: a consume site linked to every publish
    /// of its file by the legacy rule, no call path): the hops of one consume site under one parent
    /// form a group when there are two or more. `members[g]` lists a group's hop indexes in trace
    /// order, `of_hop[i]` the group of hop `i`.
    fn flow_groups(trace: &FlowTrace) -> FlowGroups {
        let mut by_site: HashMap<(Option<usize>, u32), Vec<usize>> = HashMap::new();
        for (i, hop) in trace.hops.iter().enumerate() {
            if let (true, 2, Some(first)) = (hop.fallback, hop.steps.len(), hop.steps.first()) {
                by_site
                    .entry((hop.parent, first.node.id))
                    .or_default()
                    .push(i);
            }
        }
        let mut members: Vec<Vec<usize>> = by_site.into_values().filter(|v| v.len() > 1).collect();
        members.sort();
        let mut of_hop = vec![None; trace.hops.len()];
        for (g, list) in members.iter().enumerate() {
            for &i in list {
                of_hop[i] = Some(g);
            }
        }
        // A block whose members are all `already traced` and that lists the publish sites (same
        // places, topics, confidences) of an earlier block says so in one line: the earlier block
        // holds the lines. A block that a fan_out cut touched keeps its own lines.
        let sites = |list: &[usize]| -> Vec<(u32, Option<String>, EdgeConfidence)> {
            list.iter()
                .filter_map(|&i| trace.hops.get(i)?.steps.last())
                .map(|st| {
                    (
                        st.node.id,
                        st.topic.as_ref().map(|t| t.to_string()),
                        st.confidence,
                    )
                })
                .collect()
        };
        let all_traced = |list: &[usize]| {
            list.iter().all(|&i| {
                trace.hops.get(i).is_some_and(|h| {
                    h.end.is_none()
                        && !h.next.is_empty()
                        && h.next
                            .iter()
                            .all(|n| n.more == 0 && matches!(n.outcome, FlowOutcome::AlreadyTraced))
                })
            })
        };
        let mut same_as = vec![None; members.len()];
        for g in 0..members.len() {
            if !all_traced(&members[g]) || Self::flow_group_cut(trace, &members[g]) > 0 {
                continue;
            }
            let mine = sites(&members[g]);
            same_as[g] = (0..g).find(|&e| same_as[e].is_none() && sites(&members[e]) == mine);
        }
        let at = (0..of_hop.len())
            .map(|i| of_hop[i].map_or(i, |g| members[g][0]))
            .collect();
        FlowGroups {
            members,
            of_hop,
            same_as,
            at,
        }
    }

    /// Publishes a fan_out cut left out of the block of the consume site of `members`.
    fn flow_group_cut(trace: &FlowTrace, members: &[usize]) -> usize {
        let Some(start) = members
            .first()
            .and_then(|&i| trace.hops.get(i))
            .and_then(|h| h.steps.first())
        else {
            return 0;
        };
        trace
            .limits
            .iter()
            .filter_map(|l| match l {
                FlowLimit::FanOut(s, _, more)
                    if *s.file == *start.node.file_path
                        && s.line == start.node.line_start
                        && s.name == start.node.name =>
                {
                    Some(*more)
                }
                _ => None,
            })
            .sum()
    }

    /// One block for a group of same-file guesses: the consume site once, then each publish of its
    /// file (forward; in reverse each consumer of the publish's file) with what follows it. Nothing is
    /// dropped: every member keeps its hop id, the hops continuing it follow as usual.
    fn flow_group(trace: &FlowTrace, groups: &FlowGroups, g: usize, files: &FlowFiles) -> String {
        let members = &groups.members[g];
        let forward = trace.direction == FlowDirection::Forward;
        let hops: Vec<&FlowHop> = members.iter().filter_map(|&i| trace.hops.get(i)).collect();
        let (Some(first), Some(last)) = (hops.first(), hops.last()) else {
            return String::new();
        };
        let Some(start) = first.steps.first() else {
            return String::new();
        };
        let weakest = |f: fn(&FlowHop) -> EdgeConfidence| {
            hops.iter()
                .map(|h| f(h))
                .max_by_key(|c| Self::flow_rank(*c))
                .map_or("none", |c| c.label())
        };
        let group_confidence = weakest(|h| h.confidence);
        let mut out = format!(
            "\n### Hop {}-{} (level {}, {}; chain {}) - same file, no call path (legacy rule, heuristic)\n",
            first.id,
            last.id,
            first.level,
            group_confidence,
            weakest(|h| h.chain_confidence),
        );
        // A fan-out cap that cut this site's list is stated here, not only in the notes.
        let cut = Self::flow_group_cut(trace, members);
        let (what, noun) = if forward {
            ("MAY publish", "publish site(s)")
        } else {
            ("MAY be reached from", "consumer site(s)")
        };
        out.push_str(&format!(
            "{}, then in this file it {what} (same-file guess, no call path): {} {noun}{}",
            Self::flow_step_text(start, forward, files),
            hops.len(),
            if cut > 0 {
                format!(
                    ", +{cut} more not followed (fan_out {})",
                    trace.bounds.fan_out
                )
            } else {
                String::new()
            }
        ));
        if let Some(e) = groups.same_as[g] {
            let name = |i: usize| trace.hops.get(i).map_or("?", |h| h.id.as_str());
            // The heading `Hop a-b` names the members when they are consecutive siblings.
            let ids: Vec<&str> = members.iter().map(|&i| name(i)).collect();
            let key = |id: &str| -> Option<(String, u64)> {
                let (prefix, last) = id.rsplit_once('.').unwrap_or(("", id));
                Some((prefix.to_string(), last.parse().ok()?))
            };
            let consecutive = ids.windows(2).all(|w| {
                matches!((key(w[0]), key(w[1])), (Some((p, a)), Some((q, b))) if p == q && b == a + 1)
            });
            // A member whose cut points at a hop listed below keeps its pointer.
            let pointers: String = hops
                .iter()
                .filter_map(|h| {
                    let text = Self::flow_next_texts(trace, groups, h, None)
                        .into_iter()
                        .find_map(|t| {
                            t.split_once(": already traced (")
                                .map(|(_, p)| p.to_string())
                        })?;
                    Some(format!("; {} ({text}", h.id))
                })
                .collect();
            out.push_str(&format!(
                ", the same sites as the block `Hop {}-{}` (`offset: {}`), every one `already traced`{}{pointers}\n",
                name(groups.members[e][0]),
                name(groups.members[e][groups.members[e].len() - 1]),
                groups.members[e][0],
                if consecutive {
                    String::new()
                } else {
                    format!(" (hops {})", Self::compact_ids(&ids))
                }
            ));
            return out;
        }
        out.push('\n');
        for hop in hops {
            let Some(step) = hop.steps.last() else {
                continue;
            };
            let nexts = Self::flow_next_texts(trace, groups, hop, step.topic.as_deref());
            let mut text = Self::flow_step_text(step, forward, files);
            // The group line says its confidence once; a member that differs keeps its own.
            if step.confidence.label() == group_confidence {
                if let Some(t) = text.strip_suffix(&format!(" [{}]", step.confidence.label())) {
                    text = t.to_string();
                }
            }
            out.push_str(&format!(
                "- {} {}{}\n",
                hop.id,
                text,
                if nexts.is_empty() {
                    String::new()
                } else {
                    format!(": {}", nexts.join("; "))
                }
            ));
        }
        out
    }

    /// Up to [`Self::NOTE_LABELS`] `` `name` (F1:3) `` labels, then `+K more`.
    fn flow_labels<T>(items: &[T], label: impl Fn(&T) -> String) -> String {
        let mut out: Vec<String> = items.iter().take(Self::NOTE_LABELS).map(label).collect();
        if items.len() > Self::NOTE_LABELS {
            out.push(format!("+{} more", items.len() - Self::NOTE_LABELS));
        }
        out.join(", ")
    }

    /// Notes of the first page: depth limits, chain ends, bounds hit.
    fn flow_notes(trace: &FlowTrace, files: &FlowFiles) -> String {
        let mut out = String::new();
        let counterpart = if trace.direction == FlowDirection::Forward {
            "consumer"
        } else {
            "producer"
        };
        let node_label =
            |n: &&ContractNode| format!("{} ({})", Self::flow_name(&n.name), files.node(n));
        if !trace.unexpanded.is_empty() {
            out.push_str(&format!(
                "\n**Depth limit reached** (event_depth {}): {} {counterpart}(s) were not expanded: {}.{}\n",
                trace.bounds.event_depth,
                trace.unexpanded.len(),
                Self::flow_labels(&trace.unexpanded, node_label),
                if trace.bounds.event_depth < mesh_core::MAX_EVENT_DEPTH {
                    format!(" Repeat with `event_depth: {}`.", trace.bounds.event_depth + 1)
                } else {
                    " This is the maximum.".to_string()
                }
            ));
        }
        if !trace.chain_end.is_empty() {
            out.push_str(&format!(
                "\n**Chain ends** at {} site(s) with no statically resolved onward {}: {}.\n",
                trace.chain_end.len(),
                if trace.direction == FlowDirection::Forward {
                    "publish"
                } else {
                    "entry"
                },
                Self::flow_labels(&trace.chain_end, node_label)
            ));
        }
        let call_depth: Vec<&FlowSite> = trace
            .limits
            .iter()
            .filter_map(|l| match l {
                FlowLimit::CallDepth(s) => Some(s),
                _ => None,
            })
            .collect();
        let fan_out: Vec<(&FlowSite, usize)> = trace
            .limits
            .iter()
            .filter_map(|l| match l {
                FlowLimit::FanOut(s, _, more) => Some((s, *more)),
                _ => None,
            })
            .collect();
        if !call_depth.is_empty() {
            out.push_str(&format!(
                "\n**Call depth limit reached** (call_depth {}) at {} callable(s) with further calls: {}. Raise `call_depth` (max {}).\n",
                trace.bounds.call_depth,
                call_depth.len(),
                Self::flow_labels(&call_depth, |s| format!(
                    "{} ({})",
                    Self::flow_name(&s.name),
                    files.site(s)
                )),
                mesh_core::MAX_CALL_DEPTH
            ));
        }
        if !fan_out.is_empty() {
            out.push_str(&format!(
                "\n**Fan-out limit reached** (fan_out {}): {}. Raise `fan_out` (max {}).\n",
                trace.bounds.fan_out,
                Self::flow_labels(&fan_out, |(s, more)| format!(
                    "{} ({}) +{more} more",
                    Self::flow_name(&s.name),
                    files.site(s)
                )),
                mesh_core::MAX_FAN_OUT
            ));
        }
        if trace.capped {
            out.push_str(&format!(
                "\n**Hop limit reached**: the trace stopped at {} hops. Narrow the entry or lower `event_depth`.\n",
                mesh_core::MAX_FLOW_HOPS
            ));
        }
        if trace.hidden > 0 {
            out.push_str(&format!(
                "\n*{} site(s) in test files left out (`include_tests: true` to follow them).*\n",
                trace.hidden
            ));
        }
        out
    }
}
