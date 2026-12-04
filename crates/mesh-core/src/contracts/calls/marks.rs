//! Entry and sink callables declared by `[[engines.calls.mark]]` (9.0 T94). A matched entry is
//! an entry of the calls layer like a consumer or a route (the derive keeps what it reaches); a
//! matched sink is kept like a producer (the derive keeps the paths that reach it). Selectors are
//! language-agnostic: they read the callables, the file path and the heritage facts only.

use super::*;
use crate::config::MarkRole;
use crate::contracts::marks::{CompiledMark, Display};

/// Most callables one rule may mark; past it the rest are dropped and counted
/// (`CallStats::mark_capped`).
pub const MAX_MARKED_PER_RULE: usize = 20_000;

/// The callables the mark rules select, by global callable index. A callable keeps the first
/// matching rule (configured order) of each role.
#[derive(Default)]
pub(super) struct MarkedSet {
    pub(super) entries: BTreeMap<usize, usize>,
    pub(super) sinks: BTreeMap<usize, usize>,
    /// (configured index, callables matched) of every compiled rule.
    pub(super) hits: Vec<(usize, usize)>,
    /// Rules cut at [`MAX_MARKED_PER_RULE`].
    pub(super) capped: usize,
}

impl<'g> Deriver<'g> {
    /// Every transitive subclass of every type named `base`, the bases excluded. A type whose
    /// heritage NAMES `base` as text also seeds, defined or not: a framework base (Django's
    /// `BaseCommand`) lives outside the workspace and resolves to no type, so only the text of
    /// `class X(BaseCommand)` finds its subclasses (a homonym base elsewhere seeds too).
    pub(super) fn subclasses_of(&self, base: &str) -> BTreeSet<TypeKey<'g>> {
        let mut seen: FastSet<TypeKey<'g>> =
            self.types.keys().copied().filter(|k| k.1 == base).collect();
        let mut subs: BTreeSet<TypeKey<'g>> = BTreeSet::new();
        for (&k, t) in &self.types {
            if t.extends
                .iter()
                .chain(&t.implements)
                .any(|h| names_base(h, base))
                && seen.insert(k)
            {
                subs.insert(k);
            }
        }
        let mut queue: VecDeque<TypeKey<'g>> = seen.iter().copied().collect();
        while let Some(c) = queue.pop_front() {
            for &s in self.subtypes.get(&c).map_or(&[][..], Vec::as_slice) {
                if seen.insert(s) {
                    subs.insert(s);
                    queue.push_back(s);
                }
            }
        }
        subs
    }

    pub(super) fn marked_callables(&self) -> MarkedSet {
        let mut set = MarkedSet::default();
        if self.graph.marks.is_empty() {
            return set;
        }
        // Root-relative, so a rule reads the same tree wherever it is checked out.
        let paths: Vec<String> = self
            .files
            .iter()
            .map(|(p, _)| rule_path(p, &self.graph.mark_roots))
            .collect();
        for (ri, rule) in self.graph.marks.iter().enumerate() {
            let subs = rule.extends.as_deref().map(|b| self.subclasses_of(b));
            let mut found = 0;
            'files: for (i, (_, f)) in self.files.iter().enumerate() {
                if rule
                    .path
                    .as_ref()
                    .is_some_and(|alts| !alts.iter().any(|g| g.is_match(paths[i].as_str())))
                {
                    continue;
                }
                for (k, c) in f.facts.callables.iter().enumerate() {
                    if !selects(rule, subs.as_ref(), i, c) {
                        continue;
                    }
                    if found >= MAX_MARKED_PER_RULE {
                        set.capped += 1;
                        break 'files;
                    }
                    found += 1;
                    let target = match rule.role {
                        MarkRole::Entry => &mut set.entries,
                        MarkRole::Sink => &mut set.sinks,
                    };
                    target.entry(self.offsets[i] + k).or_insert(ri);
                }
            }
            set.hits.push((rule.index, found));
        }
        set
    }

    /// The name a marked callable is printed with (`None`: its own).
    pub(super) fn display_name(&self, rule: usize, c: &CallableFact) -> Option<CompactStr> {
        let owner = c.owner.as_deref()?;
        match self.graph.marks.get(rule)?.display? {
            Display::Owner => Some(CompactStr::new(owner)),
            Display::OwnerMethod => Some(CompactStr::new(format!("{owner}.{}", c.name))),
        }
    }
}

/// Whether the heritage text `h` (`Base`, `pkg.Base`, `Base<T>`, `Base[T]`) names `base`.
fn names_base(h: &str, base: &str) -> bool {
    let bare = h.split(['<', '[']).next().unwrap_or(h).trim();
    bare.rsplit('.').next() == Some(base)
}

/// The path a `path` selector is matched against: relative to the most specific root holding
/// `path`, `/`-separated; the whole path when no root holds it.
fn rule_path(path: &std::path::Path, roots: &[std::path::PathBuf]) -> String {
    let root = roots
        .iter()
        .filter(|r| path.starts_with(r))
        .max_by_key(|r| r.components().count());
    let rel = root.and_then(|r| path.strip_prefix(r).ok()).unwrap_or(path);
    rel.to_string_lossy().replace('\\', "/")
}

/// Whether callable `c` of file `file` satisfies every selector of `rule` but its path
/// (checked per file by the caller). `subs` is the subclass set when the rule has `extends`.
fn selects(
    rule: &CompiledMark,
    subs: Option<&BTreeSet<TypeKey<'_>>>,
    file: usize,
    c: &CallableFact,
) -> bool {
    if let Some(subs) = subs {
        match c.owner.as_deref() {
            Some(o) if subs.contains(&(file, o)) => {}
            _ => return false,
        }
    }
    if let Some(m) = &rule.method {
        if c.owner.is_none() || !m.is_match(c.name.as_str()) {
            return false;
        }
    }
    if let Some(n) = &rule.name {
        // `Owner.name` is matched only by a glob that names an owner (has a dot).
        let hit = match &c.owner {
            Some(o) if rule.name_qualified => n.is_match(format!("{o}.{}", c.name)),
            _ => n.is_match(c.name.as_str()),
        };
        if !hit {
            return false;
        }
    }
    true
}
