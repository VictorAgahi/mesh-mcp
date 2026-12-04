//! What the Java, Go and Python call extractors share with the TypeScript one
//! (`ts_calls`): the walk that tracks the enclosing callable and records the call
//! sites a language's `classify` names, de-duplicated and capped per file.

use super::ts_calls::{walk, Builder, MAX_CALL_SITES_PER_FILE};
use mesh_core::{
    arg_method_names, ArgGate, CallArg, CallFact, CallReceiver, CallableFact, CompactStr,
};
use std::collections::{HashMap, HashSet};
use tree_sitter::Node;

/// A call site: the callee name and how it is reached.
pub(super) type Site = (CompactStr, CallReceiver);

/// The arguments read at a call site: (position, method names), see [`read_call_args`].
pub(super) type ReadArgs = Vec<(u8, CompactStr)>;

/// Dedup key of a call site: (caller, callee, receiver, arguments read).
pub(super) type SiteKey = (u32, CompactStr, CallReceiver, ReadArgs);

/// Walks `root` in document order. For every node inside a recorded callable,
/// `classify(node, caller, callable)` returns the call site the node is (the callee
/// name and how it is reached) or `None`; it may also keep its own per-callable state
/// (a Java local that shadows a field). Sites are de-duplicated per (caller, callee,
/// receiver), the first line kept, and capped at [`MAX_CALL_SITES_PER_FILE`]
/// (`CallFacts::capped`).
pub(super) fn collect_sites<'t>(
    b: &mut Builder,
    root: Node<'t>,
    classify: &mut dyn FnMut(Node<'t>, u32, &CallableFact) -> Option<Site>,
) {
    collect_sites_with_args(b, root, classify, &mut |_, _| Vec::new());
}

/// [`collect_sites`] that also records, through `args(node, callee)`, the arguments an
/// argument-form dispatch rule reads (`CallFacts::call_args`). A site with arguments is kept per
/// distinct argument text: `fire(A.X)` and `fire(A.Y)` in one callable are two sites.
pub(super) fn collect_sites_with_args<'t>(
    b: &mut Builder,
    root: Node<'t>,
    classify: &mut dyn FnMut(Node<'t>, u32, &CallableFact) -> Option<Site>,
    args: &mut dyn FnMut(Node<'t>, &str) -> ReadArgs,
) {
    let mut seen: HashSet<SiteKey> = HashSet::new();
    let mut call_args: Vec<CallArg> = Vec::new();
    let mut sites: Vec<CallFact> = Vec::new();
    let mut capped = false;
    // Enclosing callable tracked on the way down (end byte, index): asking each call
    // for its ancestors is quadratic in tree-sitter (`Node::parent` walks from the root).
    let mut open: Vec<(usize, u32)> = Vec::new();
    let callable_at = &b.callable_at;
    let callables = &b.facts.callables;
    walk(root, &mut |node| {
        while open
            .last()
            .is_some_and(|&(end, _)| end <= node.start_byte())
        {
            open.pop();
        }
        if let Some(&idx) = callable_at.get(&node.start_byte()) {
            let same = callables.get(idx as usize).is_some_and(|c| {
                c.line_start == node.start_position().row as u32 + 1
                    && c.line_end == node.end_position().row as u32 + 1
            });
            if same && open.last().is_none_or(|&(_, top)| top != idx) {
                open.push((node.end_byte(), idx));
            }
        }
        let Some(&(_, caller)) = open.last() else {
            return;
        };
        let Some(fact) = callables.get(caller as usize) else {
            return;
        };
        let Some((callee, receiver)) = classify(node, caller, fact) else {
            return;
        };
        let read = args(node, callee.as_str());
        if !seen.insert((caller, callee.clone(), receiver.clone(), read.clone())) {
            return;
        }
        if sites.len() >= MAX_CALL_SITES_PER_FILE {
            capped = true;
            return;
        }
        call_args.extend(
            read.into_iter()
                .map(|(pos, text)| CallArg(sites.len() as u32, pos, text)),
        );
        sites.push(CallFact {
            caller,
            callee,
            receiver,
            line: node.start_position().row as u32 + 1,
        });
    });
    b.facts.call_args = call_args;
    b.facts.call_sites = sites;
    b.facts.capped |= capped;
}

/// The positional argument `pos` (1-based) of the call `call`: `None` when the call has fewer, or
/// when an argument of a kind in `unreliable` (a keyword or a spread) comes at or before it, so
/// that the position no longer tells which value it is.
pub(super) fn positional_arg<'t>(
    call: Node<'t>,
    pos: usize,
    unreliable: &[&str],
) -> Option<Node<'t>> {
    let list = call.child_by_field_name("arguments")?;
    let mut cursor = list.walk();
    let mut seen = 0;
    for child in list.named_children(&mut cursor) {
        if child.kind() == "comment" {
            continue;
        }
        if unreliable.contains(&child.kind()) {
            return None;
        }
        seen += 1;
        if seen == pos {
            return Some(child);
        }
    }
    None
}

/// What `gate` asks to read at the call `call` of `callee`: for each rule position, the method
/// names its argument designates (`arg_method_names`), or an empty text when it designates none
/// (the derive counts that). The argument text itself is never kept. Empty (no allocation) when no
/// rule matches `callee`.
pub(super) fn read_call_args(
    gate: &ArgGate,
    call: Node,
    source: &[u8],
    callee: &str,
    unreliable: &[&str],
) -> ReadArgs {
    gate.positions(callee)
        .into_iter()
        .map(|pos| {
            let names = positional_arg(call, pos, unreliable)
                .and_then(|n| std::str::from_utf8(&source[n.start_byte()..n.end_byte()]).ok())
                .and_then(arg_method_names);
            (
                pos as u8,
                names.map_or_else(CompactStr::default, CompactStr::from),
            )
        })
        .collect()
}

/// Names a parameter or a local binds inside each recorded callable, in document order
/// (a call before the binding still reaches the module or package of that name). The
/// Python and Go extractors use it so that a parameter `orders` does not turn
/// `orders.save()` into a call on the imported module `orders`.
///
/// shortcut: a name bound in a nested function or closure counts for the whole enclosing
/// callable, and a name bound after the call in document order is not seen; a precise
/// per-scope analysis would need a full binder, upgrade if a corpus shows false edges.
#[derive(Default)]
pub(super) struct Shadows(HashMap<u32, HashSet<CompactStr>>);

impl Shadows {
    pub(super) fn bind(&mut self, caller: u32, name: &str) {
        self.0
            .entry(caller)
            .or_default()
            .insert(CompactStr::new(name));
    }

    pub(super) fn has(&self, caller: u32, name: &str) -> bool {
        self.0.get(&caller).is_some_and(|s| s.contains(name))
    }
}

/// Whether `name` is a plain identifier (letters, digits, `_`, `$`; not starting with a digit).
pub(super) fn is_ident(name: &str) -> bool {
    name.chars()
        .next()
        .is_some_and(|c| c.is_alphabetic() || c == '_' || c == '$')
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '$')
}

/// Keeps the injections whose field some recorded call site goes through (a field
/// nothing calls through cannot give an edge), then the imports a kept fact names: an
/// injected or inherited type, a namespace or imported function called, written as
/// `local` or `local.Name`. Wildcard imports stay.
pub(super) fn prune_unused(b: &mut Builder) {
    let called: HashSet<&str> = b
        .facts
        .call_sites
        .iter()
        .filter_map(|s| match &s.receiver {
            CallReceiver::InjectedField(f) | CallReceiver::InheritedField(f) => Some(f.as_str()),
            _ => None,
        })
        .collect();
    let kept: Vec<_> = b
        .facts
        .injections
        .iter()
        .filter(|i| called.contains(i.field.as_str()))
        .cloned()
        .collect();
    b.facts.injections = kept;
    let used: HashSet<&str> = b
        .facts
        .injections
        .iter()
        .map(|i| i.declared_type.as_str())
        .chain(
            b.facts
                .types
                .iter()
                .flat_map(|t| t.extends.iter().chain(&t.implements))
                .map(CompactStr::as_str),
        )
        .chain(b.facts.call_sites.iter().filter_map(|s| match &s.receiver {
            CallReceiver::Namespace(ns) => Some(ns.as_str()),
            CallReceiver::ImportedSymbol => Some(s.callee.as_str()),
            CallReceiver::Constructed(t) | CallReceiver::ConstructedLocal(t) => Some(t.as_str()),
            _ => None,
        }))
        // A handler an entry registration names (`signal.connect(handler)`) is used too.
        .chain(b.facts.entry_refs.iter().filter_map(|r| match &r.receiver {
            CallReceiver::Namespace(ns) => Some(ns.as_str()),
            CallReceiver::ImportedSymbol => Some(r.callee.as_str()),
            _ => None,
        }))
        .collect();
    let imports: Vec<_> = b
        .facts
        .imports
        .iter()
        .filter(|i| i.local == "*" || used.iter().any(|u| names_import(u, i.local.as_str())))
        .cloned()
        .collect();
    b.facts.imports = imports;
}

/// Whether a (possibly qualified) type name `declared` starts with the namespace `local`.
pub(super) fn names_import(declared: &str, local: &str) -> bool {
    declared == local
        || declared
            .strip_prefix(local)
            .is_some_and(|rest| rest.starts_with('.'))
}
