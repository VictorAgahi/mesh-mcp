//! Call edges declared by `[[engines.calls.dispatch]]` (9.0 T93), derived next to the resolved
//! ones. A receiver-form rule resolves the `Local` call sites an extractor recorded for its
//! receiver name; an argument rule reads the argument the extractor recorded at each call site
//! whose callee matches (the caller of that site reaches `Class.<m>`); the fan-out and table forms
//! read callables and heritage only. Every edge is
//! `heuristic` (`ambiguous` when a receiver rule meets several candidates), carries its rule's
//! reason in the edge metadata, and is never `exact`.

use super::*;
use crate::contracts::dispatch::Shape;

/// Most edges one rule may declare; past it the rest are dropped and counted
/// (`CallStats::dispatch_capped`).
pub const MAX_DECLARED_EDGES_PER_RULE: usize = 20_000;

/// One declared edge between two global callable indices.
pub(super) struct Declared {
    pub(super) caller: usize,
    pub(super) target: usize,
    /// The call site's line; 0 for a fan-out or table edge, which has no call site.
    pub(super) line: u32,
    pub(super) confidence: EdgeConfidence,
    /// Position in `ContractGraph::dispatch`.
    pub(super) rule: usize,
}

#[derive(Default)]
pub(super) struct DeclaredSet {
    pub(super) edges: Vec<Declared>,
    /// (configured index, edges found) of every compiled rule.
    pub(super) hits: Vec<(usize, usize)>,
    /// Rules cut at [`MAX_DECLARED_EDGES_PER_RULE`].
    pub(super) capped: usize,
    /// Call sites an argument rule matched by callee but could not read a target from.
    pub(super) arg_unresolved: usize,
}

impl<'g> Deriver<'g> {
    pub(super) fn declared_edges(&self) -> DeclaredSet {
        let mut set = DeclaredSet::default();
        let rules = &self.graph.dispatch;
        if rules.is_empty() {
            return set;
        }
        let mut by_class: FastMap<&str, Vec<TypeKey<'g>>> = FastMap::default();
        for &key in self.types.keys() {
            by_class.entry(key.1).or_default().push(key);
        }
        for v in by_class.values_mut() {
            v.sort_unstable();
        }
        let classes = |name: &str| by_class.get(name).map_or(&[][..], Vec::as_slice);
        for (ri, rule) in rules.iter().enumerate() {
            let mut edges: Vec<Declared> = Vec::new();
            match &rule.shape {
                Shape::Receiver {
                    receiver,
                    class,
                    method,
                } => {
                    'sites: for (i, (_, f)) in self.files.iter().enumerate() {
                        for site in &f.facts.call_sites {
                            if edges.len() > MAX_DECLARED_EDGES_PER_RULE {
                                break 'sites;
                            }
                            if !matches!(&site.receiver, CallReceiver::Local(n) if n == receiver) {
                                continue;
                            }
                            let m = method.as_deref().unwrap_or(site.callee.as_str());
                            let targets: BTreeSet<usize> = classes(class)
                                .iter()
                                .filter(|k| self.lang[k.0] == self.lang[i])
                                .filter_map(|&k| self.find_method(k, m))
                                .collect();
                            let confidence = if targets.len() > 1 {
                                EdgeConfidence::Ambiguous
                            } else {
                                EdgeConfidence::Heuristic
                            };
                            let caller = self.offsets[i] + site.caller as usize;
                            edges.extend(targets.into_iter().map(|target| Declared {
                                caller,
                                target,
                                line: site.line,
                                confidence,
                                rule: ri,
                            }));
                        }
                    }
                }
                Shape::CalleeArg {
                    callee,
                    arg,
                    class,
                    prefix,
                    suffix,
                } => {
                    'args: for (i, (_, f)) in self.files.iter().enumerate() {
                        for &CallArg(si, pos, ref methods) in &f.facts.call_args {
                            let site = f.facts.call_sites.get(si as usize);
                            debug_assert!(site.is_some(), "call_args names a missing call site");
                            let Some(site) = site else {
                                continue;
                            };
                            if usize::from(pos) != *arg || !callee.is_match(site.callee.as_str()) {
                                continue;
                            }
                            if edges.len() > MAX_DECLARED_EDGES_PER_RULE {
                                break 'args;
                            }
                            if methods.is_empty() {
                                set.arg_unresolved += 1;
                                continue;
                            }
                            let caller = self.offsets[i] + site.caller as usize;
                            for m in methods.split(' ') {
                                let name = format!("{prefix}{m}{suffix}");
                                let targets: BTreeSet<usize> = classes(class)
                                    .iter()
                                    .filter(|k| self.lang[k.0] == self.lang[i])
                                    .filter_map(|&k| self.find_method(k, &name))
                                    .filter(|&t| t != caller)
                                    .collect();
                                let confidence = if targets.len() > 1 {
                                    EdgeConfidence::Ambiguous
                                } else {
                                    EdgeConfidence::Heuristic
                                };
                                edges.extend(targets.into_iter().map(|target| Declared {
                                    caller,
                                    target,
                                    line: site.line,
                                    confidence,
                                    rule: ri,
                                }));
                            }
                        }
                    }
                }
                Shape::FanOut {
                    class,
                    method,
                    base,
                } => {
                    let subs = self.subclasses_of(base);
                    'files: for (i, (_, f)) in self.files.iter().enumerate() {
                        for (k, c) in f.facts.callables.iter().enumerate() {
                            if c.owner.as_deref() != Some(class.as_str())
                                || !method.is_match(c.name.as_str())
                            {
                                continue;
                            }
                            for &(sf, sname) in &subs {
                                if edges.len() > MAX_DECLARED_EDGES_PER_RULE {
                                    break 'files;
                                }
                                if self.lang[sf] != self.lang[i] {
                                    continue;
                                }
                                let caller = self.offsets[i] + k;
                                if let Some(&target) =
                                    self.methods.get(&(sf, sname, c.name.as_str()))
                                {
                                    if target != caller {
                                        edges.push(Declared {
                                            caller,
                                            target,
                                            line: 0,
                                            confidence: EdgeConfidence::Heuristic,
                                            rule: ri,
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
                Shape::Table {
                    caller,
                    class,
                    method,
                } => {
                    // (global index, file) of every method of a class named `class` matching `method`.
                    let mut targets: Vec<(usize, usize)> = Vec::new();
                    for &(kf, _) in classes(class) {
                        let (_, f) = self.files[kf];
                        for (k, c) in f.facts.callables.iter().enumerate() {
                            if c.owner.as_deref() == Some(class.as_str())
                                && method.is_match(c.name.as_str())
                            {
                                targets.push((self.offsets[kf] + k, kf));
                            }
                        }
                    }
                    targets.sort_unstable();
                    targets.dedup();
                    let qualified_glob = caller.glob().glob().contains('.');
                    for (i, (_, f)) in self.files.iter().enumerate() {
                        for (k, c) in f.facts.callables.iter().enumerate() {
                            if edges.len() > MAX_DECLARED_EDGES_PER_RULE {
                                break;
                            }
                            // `Owner.name` is matched only by a glob that names an owner (has a dot).
                            let hit = match &c.owner {
                                Some(o) if qualified_glob => {
                                    caller.is_match(format!("{o}.{}", c.name))
                                }
                                _ => caller.is_match(c.name.as_str()),
                            };
                            if !hit {
                                continue;
                            }
                            let from = self.offsets[i] + k;
                            for &(target, tf) in &targets {
                                if target != from && self.lang[tf] == self.lang[i] {
                                    edges.push(Declared {
                                        caller: from,
                                        target,
                                        line: 0,
                                        confidence: EdgeConfidence::Heuristic,
                                        rule: ri,
                                    });
                                }
                                if edges.len() > MAX_DECLARED_EDGES_PER_RULE {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            set.hits.push((rule.index, edges.len()));
            if edges.len() > MAX_DECLARED_EDGES_PER_RULE {
                set.capped += 1;
                edges.truncate(MAX_DECLARED_EDGES_PER_RULE);
            }
            set.edges.extend(edges);
        }
        set
    }
}
