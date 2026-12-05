//! The calls layer (9.0): `Callable` nodes and `Calls` edges between an entry
//! (a consumer, an HTTP route) and a producer, resolved without a type checker
//! from per-file call facts.
//!
//! Raw facts ([`CallFacts`], one record per file, language-agnostic) are stored by
//! [`ContractGraph::add_call_facts`] and dropped with their file by `patch_files`.
//! After every reconcile, full or delta, [`ContractGraph::derive_calls`] rebuilds
//! the whole layer from the current facts: it is never journaled, so it cannot
//! drift from a full rebuild. Its index pass is linear in ALL files with facts
//! (resolution only in the candidate files), and it is skipped when no re-folded
//! file has call facts or no file holds both kinds of endpoint.
//!
//! What stays in memory, and when. Every non-test, non-generated file with facts is
//! folded whole: a full build holds all of them until its one derive, because a file is
//! on a path or not only once every entry and producer is known (design note 6.5 asked
//! for fold-time pruning; that is impossible in one pass). TypeScript files keep their
//! facts for good. For Java, Go and Python files, the derive that follows a fold drops
//! the CALL SITES of every file off all entry -> producer paths (the bulk of a file's
//! facts; only a candidate file's are ever resolved) and keeps its callables, imports,
//! injections and types, which decide which files lie on a path. A file that a later
//! edit brings onto a path is reported by [`ContractGraph::call_files_missing_sites`]
//! and the indexer re-extracts it in one restoring pass; until then its calls resolve
//! to nothing (counted in `IndexHealth`, never silent). A fresh build prunes exactly
//! the files a live graph does, so the two give the same layer. The previous layer is
//! freed before a derive builds the next one.
//!
//! Languages (by file extension, [`Lang`]): TypeScript resolves relative module
//! specifiers; Java types resolve through a qualified import (matched against the
//! file path), a wildcard import or the package, which is the directory; Go
//! resolves a package-qualified call through the directory an import path's tail
//! names, sees every file of its own directory, files methods under the file
//! declaring the receiver type and matches interfaces to struct types by method
//! set (at most [`MAX_STRUCTURAL_IMPLS`]); Python resolves relative and absolute
//! dotted module imports, `from pkg import mod` and package `__init__` re-exports.
//! A path that matches several files resolves to the closest to the importer, a
//! tie to nothing.
//!
//! Derivation, in order:
//! 1. File-level pruning: a file takes part only when it lies on an import path
//!    (plus implementation links, see below) from an entry file to a producer
//!    file: forward BFS from the entry files intersected with backward BFS from
//!    the producer files, over bitsets indexed by file.
//! 2. Resolution of the candidate files' call sites (rules of the v9 design note):
//!    `this.m()` through the class and its base classes; `this.dep.m()` through the
//!    declared type of an injected field, an interface or abstract class resolving
//!    to every implementation (one candidate `exact`, several `ambiguous`); an
//!    imported function through its import binding (re-exports followed); a
//!    same-module function. Anything else gives no edge: no global bare-name guess.
//! 3. Callable-level pruning: only the callables on a call path from an entry
//!    callable (the one enclosing a consumer or route node, by line containment)
//!    to a producer callable (enclosing a producer node) are materialized, with the
//!    `Calls` edges between them.
//!
//! Declared dispatch (9.0 T93, `[[engines.calls.dispatch]]`, `calls/declared.rs`): where the code
//! dispatches dynamically the project writes the shape in config. Rules add edges next to the
//! resolved ones: a receiver rule resolves the `Local` call sites the extractor recorded for its
//! receiver name, a fan-out rule links a class's methods to the same-named methods of every
//! subclass of a base, a table rule links every matching caller to every matching method. They
//! take part in file-level pruning (step 1: a declared edge links its two files like an import)
//! and a file holding `Local` sites keeps its sites when off every path. Each edge is `heuristic`
//! (`ambiguous` when a receiver rule meets homonym classes), never `exact`, and its metadata is
//! `declared: <reason> L<line>`, the label `trace_flow` prints.
//! An argument rule (9.0 T95, `callee` + `arg`) instead reads the argument the extractor recorded at
//! each call site whose callee matches: the caller of that site reaches `Class.<m>`, `m` named by
//! the argument (`CallFacts::call_args`), where a table rule links every caller to every target.
//! The target of a declared edge is a path leaf like a `sink`-marked callable (9.0 T97): kept when
//! an entry reaches it, even if it publishes nothing, and labelled `declared sink: <reason>, publishes
//! nothing statically resolved`. A target that goes on to a publish is an ordinary step, unlabelled;
//! an explicit `sink` or `entry` mark keeps its own label.
//!
//! Every walk is iterative with a visited set (cyclic injection, recursive calls).
//! Callable ids are `CALLABLE_ID_BASE + k` in sorted (path, line, name) order and
//! the layer is kept apart from the reconciled `nodes` / `edges`, so no existing
//! query, index or delta rule sees it unless it asks for it.

use super::*;
use serde::Deserialize;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::Arc;

mod declared;
mod marks;
pub use declared::MAX_DECLARED_EDGES_PER_RULE;
pub use marks::MAX_MARKED_PER_RULE;

/// First id of the derived `Callable` nodes. Real nodes are numbered from 0 by
/// `add_node` and never get near it.
pub const CALLABLE_ID_BASE: NodeId = 1 << 31;

/// Most call sites one derive resolves, over the whole graph. Past it the rest are
/// skipped and counted in [`CallStats::sites_skipped`], never silently.
pub const MAX_DERIVED_CALL_SITES: usize = 2_000_000;

/// `pairs` entry that came from a resolved call site, not from a dispatch rule.
const NO_RULE: u16 = u16::MAX;

/// Longest chain of base classes / re-exports followed for one lookup.
pub const MAX_TYPE_HOPS: usize = 16;

/// Most struct types a Go interface may resolve to, matched structurally (the
/// methods of the interface are a subset of the struct's). Past it the interface
/// resolves to nothing and is counted in [`CallStats::dispatch_overflow`].
pub const MAX_STRUCTURAL_IMPLS: usize = 64;

/// Most (interface, candidate struct) pairs one repository's Go interface matching
/// tests per derive. Past it the remaining interfaces of that repository get no
/// implementation and are counted in [`CallStats::pairs_capped`], never silently.
pub const MAX_STRUCTURAL_PAIRS: usize = 1_000_000;

/// Extensions a relative module specifier may omit.
const SCRIPT_EXTENSIONS: &[&str] = &["ts", "tsx", "mts", "cts", "js", "jsx", "mjs", "cjs"];

// The facts of every file are serialized into the parse cache, and a full build holds
// every file's serialized record at once before writing them: the four list element
// types below serialize as arrays (`[3,"Handle",1,"svc",25]`), not as maps with field
// names, which is about a quarter of the bytes.

/// A method or function declared in a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "CallableRepr", into = "CallableRepr")]
pub struct CallableFact {
    /// Bare name (`place`, `handleOrder`).
    pub name: CompactStr,
    /// Enclosing class / struct / module type, `None` for a free function.
    #[serde(default)]
    pub owner: Option<CompactStr>,
    /// 1-based, inclusive.
    pub line_start: u32,
    pub line_end: u32,
}

#[derive(Serialize, Deserialize)]
struct CallableRepr(CompactStr, Option<CompactStr>, u32, u32);

impl From<CallableFact> for CallableRepr {
    fn from(c: CallableFact) -> Self {
        Self(c.name, c.owner, c.line_start, c.line_end)
    }
}

impl From<CallableRepr> for CallableFact {
    fn from(r: CallableRepr) -> Self {
        Self {
            name: r.0,
            owner: r.1,
            line_start: r.2,
            line_end: r.3,
        }
    }
}

/// How a call site names its callee.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallReceiver {
    /// `this.m()` / `self.m()`.
    This,
    /// `this.field.m()`: the field's declared type is in [`CallFacts::injections`].
    InjectedField(CompactStr),
    /// `field.m()` on a bare identifier the extractor only guessed to be a field a base
    /// class declares (Java, no `this.`): resolved like an injected field, never `exact`.
    InheritedField(CompactStr),
    /// `f()` where `f` is an imported binding (the callee is the local name).
    ImportedSymbol,
    /// `f()` where `f` is a free function of the same file (Go: of the same package).
    SameModule,
    /// `ns.f()` where `ns` is an imported module or package (a Go package alias, a
    /// Python module): the callee is `f`, a free function of that module.
    Namespace(CompactStr),
    /// `name.m()` on a local, a parameter or a from-imported object (Python): recorded only when
    /// `name` is the receiver of an `[[engines.calls.dispatch]]` rule, and resolved through those
    /// rules (and as a module function when `name` binds a workspace module).
    Local(CompactStr),
    /// A call whose callee matches an argument-form `[[engines.calls.dispatch]]` rule (`callee`
    /// and `arg`) and that nothing else resolves (an unknown receiver, a callee defined outside
    /// the workspace): recorded for its argument in [`CallFacts::call_args`], it resolves to
    /// nothing by itself.
    ArgOnly,
    /// `Cls(..).m()` (Python): the receiver is a fresh instance of the class `Cls`, a from-imported
    /// or same-file class name; the callee is `m`, resolved on `Cls` like an injected field's type.
    Constructed(CompactStr),
    /// `x = Cls(..)` then `x.m()` with `x` bound once in the caller: [`Self::Constructed`] reached
    /// through a local, never better than `heuristic` (a binding after the call is not seen).
    ConstructedLocal(CompactStr),
}

/// One call site, inside a callable of the same file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "CallFactRepr", into = "CallFactRepr")]
pub struct CallFact {
    /// Index into [`CallFacts::callables`].
    pub caller: u32,
    pub callee: CompactStr,
    pub receiver: CallReceiver,
    pub line: u32,
}

/// (caller, callee, receiver kind, receiver field or namespace, line).
#[derive(Serialize, Deserialize)]
struct CallFactRepr(u32, CompactStr, u8, CompactStr, u32);

impl From<CallFact> for CallFactRepr {
    fn from(c: CallFact) -> Self {
        let (kind, name) = match c.receiver {
            CallReceiver::This => (0, CompactStr::default()),
            CallReceiver::InjectedField(f) => (1, f),
            CallReceiver::ImportedSymbol => (2, CompactStr::default()),
            CallReceiver::SameModule => (3, CompactStr::default()),
            CallReceiver::Namespace(n) => (4, n),
            CallReceiver::InheritedField(f) => (5, f),
            CallReceiver::Local(n) => (6, n),
            CallReceiver::ArgOnly => (7, CompactStr::default()),
            CallReceiver::Constructed(t) => (8, t),
            CallReceiver::ConstructedLocal(t) => (9, t),
        };
        Self(c.caller, c.callee, kind, name, c.line)
    }
}

impl TryFrom<CallFactRepr> for CallFact {
    type Error = String;

    fn try_from(r: CallFactRepr) -> Result<Self, String> {
        let receiver = match r.2 {
            0 => CallReceiver::This,
            1 => CallReceiver::InjectedField(r.3),
            2 => CallReceiver::ImportedSymbol,
            3 => CallReceiver::SameModule,
            4 => CallReceiver::Namespace(r.3),
            5 => CallReceiver::InheritedField(r.3),
            6 => CallReceiver::Local(r.3),
            7 => CallReceiver::ArgOnly,
            8 => CallReceiver::Constructed(r.3),
            9 => CallReceiver::ConstructedLocal(r.3),
            other => return Err(format!("unknown call receiver kind {other}")),
        };
        Ok(Self {
            caller: r.0,
            callee: r.1,
            receiver,
            line: r.4,
        })
    }
}

/// What an argument-form dispatch rule reads at one call site: `call_sites[site]`, positional
/// argument `pos` (1-based). `methods` is the space-joined lowercased last segment of each dotted
/// identifier the argument is (`Events.ORDER_PAID` gives `order_paid`); empty when the argument is
/// not a (list of) dotted identifier(s), is missing, is a keyword argument or is too long (the
/// derive counts it in `CallStats::dispatch_arg_unresolved`). Only the derived names are kept,
/// never the source text, so a literal argument cannot reach the cache.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallArg(pub u32, pub u8, pub CompactStr);

/// A call site that is no call of its callable but the registration of an entry on a function it
/// names: `signal.connect(handler)` (Django). `line` and `topic` identify the entry site node the
/// registration produces (the `connect` token, named after the signal); `receiver` and `callee`
/// say what `handler` is, and resolve like a call site's. [`CallReceiver::ArgOnly`] marks a handler nothing could name (a
/// lambda, a method reference): the site is still anchored by reference, on nothing, never on the
/// function that registers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryRef {
    pub line: u32,
    pub topic: CompactStr,
    pub callee: CompactStr,
    pub receiver: CallReceiver,
}

/// A field of `class` holding a dependency of type `declared_type` (a constructor
/// parameter property, an `inject(T)` field, a Spring constructor parameter, ...).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "TripleRepr", into = "TripleRepr")]
pub struct InjectionFact {
    pub class: CompactStr,
    pub field: CompactStr,
    /// The bare type name as written (`OrderService`), generics and namespaces stripped.
    pub declared_type: CompactStr,
}

/// One import binding: `local` names `exported` of `module`. A re-export
/// (`export { X } from './x'`) is recorded as an import of `X` too, and
/// `export * from './x'` as `local == exported == "*"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "TripleRepr", into = "TripleRepr")]
pub struct ImportFact {
    pub local: CompactStr,
    pub exported: CompactStr,
    /// The module as written once aliases are applied. Only a relative specifier
    /// (`./x`, `../y/z`) is resolved to a file; a package import resolves to nothing.
    pub module: CompactStr,
}

/// Three names (an injection's class, field and type; an import's local, exported and module).
#[derive(Serialize, Deserialize)]
struct TripleRepr(CompactStr, CompactStr, CompactStr);

impl From<InjectionFact> for TripleRepr {
    fn from(i: InjectionFact) -> Self {
        Self(i.class, i.field, i.declared_type)
    }
}

impl From<TripleRepr> for InjectionFact {
    fn from(r: TripleRepr) -> Self {
        Self {
            class: r.0,
            field: r.1,
            declared_type: r.2,
        }
    }
}

impl From<ImportFact> for TripleRepr {
    fn from(i: ImportFact) -> Self {
        Self(i.local, i.exported, i.module)
    }
}

impl From<TripleRepr> for ImportFact {
    fn from(r: TripleRepr) -> Self {
        Self {
            local: r.0,
            exported: r.1,
            module: r.2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TypeFactKind {
    Class,
    /// A class that cannot be instantiated itself: calls resolve to its subclasses.
    Abstract,
    Interface,
}

/// A type declared in a file, with its heritage as written (bare names).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypeFact {
    pub name: CompactStr,
    pub kind: TypeFactKind,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extends: Vec<CompactStr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub implements: Vec<CompactStr>,
    /// Method names an interface declares (Go: its structural method set, matched
    /// against the methods of struct types; empty elsewhere).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub methods: Vec<CompactStr>,
}

/// Every call fact of one file. Stored in the parse cache with the rest of the
/// file's facts: no path-typed field (the module of an import is source text).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallFacts {
    #[serde(default)]
    pub callables: Vec<CallableFact>,
    #[serde(default)]
    pub call_sites: Vec<CallFact>,
    /// Arguments read for argument-form dispatch rules, sorted by site. Empty without such a rule.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub call_args: Vec<CallArg>,
    /// Entry sites anchored on a function they name instead of the one that contains them
    /// (Django `signal.connect(handler)`), by line. Empty for every other language and shape.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entry_refs: Vec<EntryRef>,
    #[serde(default)]
    pub injections: Vec<InjectionFact>,
    #[serde(default)]
    pub imports: Vec<ImportFact>,
    #[serde(default)]
    pub types: Vec<TypeFact>,
    /// A per-file cap was hit and some facts were dropped (counted in `IndexHealth`).
    #[serde(default)]
    pub capped: bool,
}

impl CallFacts {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.callables.is_empty()
            && self.imports.is_empty()
            && self.types.is_empty()
            && self.entry_refs.is_empty()
    }

    /// Releases spare capacity: the facts of every file stay in memory for the
    /// lifetime of the graph.
    pub fn shrink_to_fit(&mut self) {
        self.callables.shrink_to_fit();
        self.call_sites.shrink_to_fit();
        self.call_args.shrink_to_fit();
        self.entry_refs.shrink_to_fit();
        self.injections.shrink_to_fit();
        self.imports.shrink_to_fit();
        self.types.shrink_to_fit();
        for t in &mut self.types {
            t.extends.shrink_to_fit();
            t.implements.shrink_to_fit();
            t.methods.shrink_to_fit();
        }
    }

    /// Appends `other`, shifting its callable indices.
    pub fn merge(&mut self, other: CallFacts) {
        let offset = self.callables.len() as u32;
        let site_offset = self.call_sites.len() as u32;
        debug_assert!(
            other
                .call_args
                .iter()
                .all(|a| (a.0 as usize) < other.call_sites.len()),
            "a call_args index must name a call site of the same file"
        );
        self.call_args.extend(
            other
                .call_args
                .into_iter()
                .map(|a| CallArg(a.0 + site_offset, a.1, a.2)),
        );
        self.entry_refs.extend(other.entry_refs);
        self.callables.extend(other.callables);
        self.call_sites
            .extend(other.call_sites.into_iter().map(|mut c| {
                c.caller += offset;
                c
            }));
        self.injections.extend(other.injections);
        self.imports.extend(other.imports);
        self.types.extend(other.types);
        self.capped |= other.capped;
    }
}

/// The stored call facts of one file.
#[derive(Debug, Clone)]
pub(super) struct FileCallFacts {
    pub(super) repo_id: RepoId,
    pub(super) package: CompactStr,
    /// Shared: a reload clones the whole graph to patch it, and the facts of the files
    /// it did not touch are by far the largest part of the layer.
    pub(super) facts: Arc<CallFacts>,
    /// The call sites were dropped after a derive found the file on no entry -> producer
    /// path (Java, Go, Python; see the module doc). Cleared when the file is re-folded.
    pub(super) sites_pruned: bool,
}

/// Counters of the last derive.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct CallStats {
    /// Files holding call facts.
    pub files_with_facts: usize,
    /// Files on an import path between an entry file and a producer file.
    pub candidate_files: usize,
    /// Call sites of the candidate files that were resolved.
    pub sites_resolved: usize,
    /// Call sites skipped past [`MAX_DERIVED_CALL_SITES`].
    pub sites_skipped: usize,
    /// Resolved callable -> callable pairs before callable-level pruning.
    pub resolved_pairs: usize,
    pub callables: usize,
    pub calls: usize,
    /// Files whose stored call facts hit a per-file cap (`CallFacts::capped`).
    pub files_capped: usize,
    /// Go interfaces left without implementations because more than
    /// [`MAX_STRUCTURAL_IMPLS`] struct types satisfy them (a calls path through such an
    /// interface is cut, counted in `IndexHealth`).
    pub dispatch_overflow: usize,
    /// Approximate bytes of the stored raw facts (vector lengths times element
    /// sizes; strings over 24 bytes, rare in identifiers, are not counted).
    pub facts_bytes: usize,
    /// Lookups (base-class, embedding and re-export walks) cut at [`MAX_TYPE_HOPS`]: a
    /// call path through a chain that deep is cut (counted in `IndexHealth`).
    pub hops_capped: usize,
    /// Go interfaces not matched against struct types because their repository hit
    /// [`MAX_STRUCTURAL_PAIRS`] (counted in `IndexHealth`).
    pub pairs_capped: usize,
    /// Files whose call sites are not retained (off every entry -> producer path).
    pub files_pruned: usize,
    /// Files on an entry -> producer path whose call sites were pruned earlier and not
    /// restored yet: the indexer re-extracts them (`call_files_missing_sites`).
    pub missing_sites: usize,
    /// `[[engines.calls.dispatch]]` rules cut at `MAX_DECLARED_EDGES_PER_RULE` (counted in
    /// `IndexHealth`).
    pub dispatch_capped: usize,
    /// Configured `[[engines.calls.dispatch]]` rules the engine does not read (invalid, or past
    /// `MAX_DISPATCH_RULES`): their declared hops are missing (counted in `IndexHealth`).
    pub dispatch_ignored: usize,
    /// Call sites of an argument-form rule (`callee` + `arg`) whose argument names no target: not
    /// a (list of) dotted identifier(s), a keyword argument, missing or too long. Their declared
    /// hops are missing (counted in `IndexHealth`).
    pub dispatch_arg_unresolved: usize,
    /// Files off every path kept whole because they hold `Local` call sites of a dispatch rule.
    pub local_files_kept: usize,
    /// `[[engines.calls.mark]]` rules cut at `MAX_MARKED_PER_RULE` (counted in `IndexHealth`).
    pub mark_capped: usize,
    /// Configured `[[engines.calls.mark]]` rules the engine does not read (invalid, or past
    /// `MAX_MARK_RULES`): their entries and sinks are missing (counted in `IndexHealth`).
    pub mark_ignored: usize,
}

/// The derived layer.
#[derive(Debug, Clone, Default)]
pub(super) struct DerivedCalls {
    /// `callables[k].id == CALLABLE_ID_BASE + k`, sorted by (path, line, name).
    pub(super) callables: Vec<ContractNode>,
    /// Sorted by (from, to).
    pub(super) edges: Vec<ContractEdge>,
    /// Per file, indices into `callables` (sorted by line).
    pub(super) by_file: HashMap<FilePath, Vec<u32>>,
    /// Entry / producer site -> the materialized callables it is anchored on besides
    /// its enclosing one (Go: the methods of the struct a `NewT` constructor builds).
    pub(super) site_anchors: HashMap<NodeId, Vec<NodeId>>,
    /// Entry sites anchored by an [`EntryRef`] (resolved or not), each with the weakest
    /// confidence of what its reference resolved to: their only anchors are the callables in
    /// `site_anchors`, never the callable that contains them.
    pub(super) ref_sites: HashMap<NodeId, EdgeConfidence>,
    pub(super) stats: CallStats,
    /// Candidate files holding no call sites (pruned by an earlier derive), sorted.
    pub(super) missing_sites: Vec<FilePath>,
    /// (configured index, edges found) per dispatch rule; empty when the derive was skipped.
    pub(super) dispatch_hits: Vec<(usize, usize)>,
    /// Marked callable -> its entry or sink mark (materialized callables only).
    pub(super) marks: HashMap<NodeId, super::marks::CallMark>,
    /// (configured index, callables matched) per mark rule; empty when the derive was skipped.
    pub(super) mark_hits: Vec<(usize, usize)>,
}

impl ContractGraph {
    /// Stores the call facts of the file at `path` (replacing any earlier ones).
    pub fn add_call_facts(
        &mut self,
        path: FilePath,
        repo_id: RepoId,
        package: CompactStr,
        facts: CallFacts,
    ) {
        self.calls_dirty = true;
        if facts.is_empty() {
            self.call_facts.remove(&path);
            return;
        }
        self.call_facts.insert(
            path,
            FileCallFacts {
                repo_id,
                package,
                facts: Arc::new(facts),
                sites_pruned: false,
            },
        );
    }

    /// Installs the `[[engines.calls.dispatch]]` rules (invalid ones skipped, see
    /// `check_dispatch_rule`). Call it before the files are folded: a config change is a full
    /// rebuild, so a graph never changes its rules afterwards.
    pub fn set_dispatch_rules(&mut self, rules: &[crate::config::DispatchRule]) {
        self.dispatch = Arc::new(super::dispatch::compile_all(rules));
        self.dispatch_ignored = rules.len() - self.dispatch.len();
        self.calls_dirty = true;
    }

    /// Installs the `[[engines.calls.mark]]` rules (invalid ones skipped, see `check_mark_rule`).
    /// Call it before the files are folded, like [`Self::set_dispatch_rules`].
    pub fn set_call_marks(
        &mut self,
        rules: &[crate::config::MarkRule],
        roots: &[std::path::PathBuf],
    ) {
        self.marks = Arc::new(super::marks::compile_all(rules));
        self.mark_roots = Arc::new(roots.to_vec());
        self.marks_ignored = rules.len() - self.marks.len();
        self.calls_dirty = true;
    }

    /// (configured index, callables matched) of every mark rule the last derive evaluated; empty
    /// when it did not run (no file with call facts, or no rule).
    pub fn call_mark_hits(&self) -> &[(usize, usize)] {
        &self.derived_calls.mark_hits
    }

    /// The entry or sink mark of a materialized callable.
    pub fn call_mark(&self, callable: NodeId) -> Option<&super::marks::CallMark> {
        self.derived_calls.marks.get(&callable)
    }

    /// (configured index, edges found) of every dispatch rule the last derive evaluated; empty
    /// when it did not run (no file holds both an entry and a producer).
    pub fn dispatch_rule_hits(&self) -> &[(usize, usize)] {
        &self.derived_calls.dispatch_hits
    }

    /// Files (Java, Go, Python) that lie on an entry -> producer path but whose call
    /// sites an earlier derive pruned, when the file was not on a path: the caller
    /// re-extracts them and stores the full facts with [`Self::add_call_facts`]. Empty
    /// after a fresh build (nothing is pruned before the first derive).
    pub fn call_files_missing_sites(&self) -> &[FilePath] {
        &self.derived_calls.missing_sites
    }

    /// The derived `Callable` nodes, sorted by (path, line, name).
    pub fn callable_nodes(&self) -> &[ContractNode] {
        &self.derived_calls.callables
    }

    /// The derived `Calls` edges, sorted by (from, to).
    pub fn call_edges(&self) -> &[ContractEdge] {
        &self.derived_calls.edges
    }

    pub fn call_stats(&self) -> CallStats {
        self.derived_calls.stats
    }

    /// The smallest materialized `Callable` of `node`'s file whose lines contain
    /// `node.line_start`: how a consumer or producer node is anchored on the
    /// method or function that handles or publishes. `None` when the node is on no
    /// resolved call path (or at module level).
    pub fn enclosing_callable(&self, node: &ContractNode) -> Option<&ContractNode> {
        // A site anchored by reference (`signal.connect(handler)`) is no part of the function
        // that registers it.
        if self.is_ref_anchored(node) {
            return None;
        }
        let ids = self.derived_calls.by_file.get(&node.file_path)?;
        ids.iter()
            .filter_map(|&k| self.derived_calls.callables.get(k as usize))
            .filter(|c| c.line_start <= node.line_start && node.line_start <= c.line_end)
            .min_by_key(|c| (c.line_end - c.line_start, c.line_start, c.id))
    }

    /// Whether `node` is an entry site anchored by an [`EntryRef`]: its callables are the ones the
    /// reference resolved to (possibly none), and the facts' enclosing function is not its owner.
    ///
    /// Decided from the stored facts, so a file off every entry -> producer path answers too.
    pub fn is_ref_anchored(&self, node: &ContractNode) -> bool {
        self.entry_refs_of(node).next().is_some()
    }

    /// The registrations of `node`: the references of its file at its line, for its signal.
    fn entry_refs_of<'a>(&'a self, node: &'a ContractNode) -> impl Iterator<Item = &'a EntryRef> {
        let refs = (node.kind == NodeKind::EventStream)
            .then(|| self.call_facts.get(&node.file_path))
            .flatten()
            .map_or(&[][..], |f| f.facts.entry_refs.as_slice());
        refs.iter()
            .filter(move |r| r.line as usize == node.line_start && r.topic == node.name)
    }

    /// The handler a reference-anchored site registers, as written (`None` when it names nothing
    /// the extractor could read, or when several registrations share the line and signal).
    pub fn ref_handler_name(&self, node: &ContractNode) -> Option<CompactStr> {
        let mut refs = self.entry_refs_of(node);
        let r = refs
            .next()
            .filter(|r| r.receiver != CallReceiver::ArgOnly)?;
        refs.next().is_none().then(|| r.callee.clone())
    }

    /// Whether the callable `x` is where the site `node` lives, not an inference: its enclosing
    /// callable, or for a site anchored by reference one its reference resolved to exactly.
    pub(super) fn owns_site(&self, node: &ContractNode, x: NodeId) -> bool {
        if !self.is_ref_anchored(node) {
            return self.enclosing_callable(node).is_some_and(|c| c.id == x);
        }
        self.derived_calls.ref_sites.get(&node.id) == Some(&EdgeConfidence::Exact)
            && self
                .derived_calls
                .site_anchors
                .get(&node.id)
                .is_some_and(|a| a.contains(&x))
    }

    /// `Owner.name` of the smallest callable the stored facts of `node`'s file place around
    /// its line: names a handler that reaches no publish and so was not materialized.
    pub fn fact_callable_name(&self, node: &ContractNode) -> Option<CompactStr> {
        let line = u32::try_from(node.line_start).ok()?;
        let facts = &self.call_facts.get(&node.file_path)?.facts;
        let c = facts
            .callables
            .iter()
            .filter(|c| c.line_start <= line && line <= c.line_end)
            .min_by_key(|c| (c.line_end - c.line_start, c.line_start))?;
        Some(match &c.owner {
            Some(o) => CompactStr::new(format!("{o}.{}", c.name)),
            None => c.name.clone(),
        })
    }

    /// Every materialized callable `node` (an entry or producer site) is anchored
    /// on: its [`Self::enclosing_callable`], then the methods of the struct a Go
    /// constructor builds when the site lies in that constructor. Sorted by id.
    pub fn site_callables(&self, node: &ContractNode) -> Vec<&ContractNode> {
        let mut out: Vec<&ContractNode> = self.enclosing_callable(node).into_iter().collect();
        out.extend(
            self.derived_calls
                .site_anchors
                .get(&node.id)
                .map(Vec::as_slice)
                .unwrap_or(&[])
                .iter()
                .filter_map(|&id| self.get_node(id)),
        );
        out.sort_by_key(|c| c.id);
        out.dedup_by_key(|c| c.id);
        out
    }

    /// (files whose facts were capped, approximate bytes of all stored facts, files
    /// whose call sites are pruned).
    fn raw_fact_totals(&self) -> (usize, usize, usize) {
        use std::mem::size_of;
        let mut capped = 0;
        let mut bytes = 0;
        let mut pruned = 0;
        for f in self.call_facts.values() {
            let c = &f.facts;
            capped += usize::from(c.capped);
            pruned += usize::from(f.sites_pruned);
            bytes += c.callables.len() * size_of::<CallableFact>()
                + c.call_sites.len() * size_of::<CallFact>()
                + c.call_args.len() * size_of::<CallArg>()
                + c.injections.len() * size_of::<InjectionFact>()
                + c.imports.len() * size_of::<ImportFact>()
                + c.types.len() * size_of::<TypeFact>()
                + c.types
                    .iter()
                    .map(|t| {
                        (t.extends.len() + t.implements.len() + t.methods.len())
                            * size_of::<CompactStr>()
                    })
                    .sum::<usize>();
        }
        (capped, bytes, pruned)
    }

    /// Drops the call sites of `paths` (files off every entry -> producer path): the
    /// callables, imports, injections and types stay, they decide which files lie on a
    /// path and how a call from a candidate file resolves. Sites are the bulk of a
    /// file's facts and only a candidate file's are ever resolved.
    fn prune_call_sites(&mut self, paths: &[FilePath]) {
        for path in paths {
            let Some(f) = self.call_facts.get_mut(path) else {
                continue;
            };
            if f.sites_pruned || f.facts.call_sites.is_empty() {
                continue;
            }
            // Unique right after a fold; shared with the previous snapshot after a graph
            // clone, in which case the file gets a slimmed copy and the old one is freed
            // with that snapshot.
            match Arc::get_mut(&mut f.facts) {
                Some(facts) => {
                    facts.call_sites = Vec::new();
                    facts.call_args = Vec::new();
                }
                None => {
                    let mut slim = (*f.facts).clone();
                    slim.call_sites = Vec::new();
                    slim.call_args = Vec::new();
                    f.facts = Arc::new(slim);
                }
            }
            f.sites_pruned = true;
        }
    }

    /// A file holding `Local` call sites or read arguments while dispatch rules exist keeps its
    /// sites whole (a caller of a dispatching helper links to its targets only through them): they are the
    /// only link from a parameter or local receiver (no import) to its dispatch targets, and only a
    /// candidate file's sites are re-extracted. Used by both branches of the derive.
    fn holds_local_sites(&self, f: &FileCallFacts) -> bool {
        !self.dispatch.is_empty()
            && (!f.facts.call_args.is_empty()
                || f.facts
                    .call_sites
                    .iter()
                    .any(|s| matches!(s.receiver, CallReceiver::Local(_))))
    }

    /// Whether some file with call facts holds an entry (consumer, route, gRPC
    /// handler) and some file holds a producer.
    fn has_entry_and_producer(&self) -> bool {
        // A mark rule makes any callable an entry or a sink, and the target of a dispatch rule
        // is a leaf: only the derive can tell.
        if (!self.marks.is_empty() || !self.dispatch.is_empty()) && !self.call_facts.is_empty() {
            return true;
        }
        let producers: HashSet<NodeId> = self.topic_producers.values().flatten().copied().collect();
        let consumers: HashSet<NodeId> = self.topic_consumers.values().flatten().copied().collect();
        let (mut entry, mut producer) = (false, false);
        for path in self.call_facts.keys() {
            for id in self.get_nodes_for_file(path) {
                producer |= producers.contains(id);
                entry |= consumers.contains(id)
                    || self.nodes.get(id).is_some_and(|n| n.kind.is_entry_site());
                if entry && producer {
                    return true;
                }
            }
        }
        false
    }

    /// Marks the layer stale when node `id` lives in a file with call facts.
    pub(super) fn touch_calls_node(&mut self, id: NodeId) {
        if !self.calls_dirty {
            if let Some(node) = self.nodes.get(&id) {
                self.calls_dirty = self.call_facts.contains_key(&node.file_path);
            }
        }
    }

    /// The smallest declaration of `node`'s file whose lines contain `node`, for a call-site
    /// producer or consumer node; `None` for any other node or at module level. The
    /// smallest non-topic node wins; a topic / stream / queue node strictly larger than `node`
    /// (a Celery task) is the fallback, never one named after a consumed topic.
    pub fn enclosing_declaration(&self, node: &ContractNode) -> Option<&ContractNode> {
        if !matches!(
            node.kind,
            NodeKind::KafkaTopic | NodeKind::EventStream | NodeKind::Queue
        ) {
            return None;
        }
        super::event_diff::declaration_of(
            self.get_nodes_for_file(&node.file_path)
                .iter()
                .filter_map(|id| self.nodes.get(id)),
            node,
        )
    }

    /// Rebuilds the calls layer from the stored facts (see the module doc), or keeps
    /// it when nothing it reads changed since the last derive: everything it reads is
    /// a file's call facts and the nodes of files with call facts, and a file's nodes
    /// only change through `patch_files` + re-fold, which replaces its call facts.
    pub fn derive_calls(&mut self) {
        if !self.calls_dirty {
            return;
        }
        self.calls_dirty = false;
        let started = std::time::Instant::now();
        // Nothing reads the previous layer: free it before the new one is built (the graph
        // of a reload is a clone of the live one, and the live snapshot keeps its own
        // copy). `run` cannot fail; only a panic would leave the layer empty, and that
        // unwinds the whole reload.
        self.derived_calls = DerivedCalls::default();
        // No path can exist without both an entry and a producer among the files
        // with facts: skip the index (a whole workspace without events).
        let indexed;
        let prune: Vec<FilePath> = if self.has_entry_and_producer() {
            let deriver = Deriver::new(self);
            indexed = started.elapsed();
            let (derived, off_path) = deriver.run();
            self.derived_calls = derived;
            off_path
        } else {
            indexed = started.elapsed();
            self.derived_calls.stats.files_with_facts = self.call_facts.len();
            let mut kept = 0;
            let prune = self
                .call_facts
                .iter()
                .filter(|(p, _)| lang_of(&p.to_string_lossy()) != Lang::Script)
                .filter(|(_, f)| {
                    let keep = self.holds_local_sites(f);
                    kept += usize::from(keep);
                    !keep
                })
                .map(|(p, _)| p.clone())
                .collect();
            self.derived_calls.stats.local_files_kept = kept;
            prune
        };
        self.prune_call_sites(&prune);
        let (files_capped, facts_bytes, files_pruned) = self.raw_fact_totals();
        self.derived_calls.stats.files_capped = files_capped;
        self.derived_calls.stats.facts_bytes = facts_bytes;
        self.derived_calls.stats.files_pruned = files_pruned;
        self.derived_calls.stats.dispatch_ignored = self.dispatch_ignored;
        self.derived_calls.stats.mark_ignored = self.marks_ignored;
        let s = self.derived_calls.stats;
        if tracing::enabled!(target: "mesh::calls", tracing::Level::DEBUG) {
            let mut n = [0usize; 5];
            let mut by_receiver = [0usize; 10];
            for f in self.call_facts.values() {
                let c = &f.facts;
                for site in &c.call_sites {
                    by_receiver[match site.receiver {
                        CallReceiver::This => 0,
                        CallReceiver::InjectedField(_) => 1,
                        CallReceiver::ImportedSymbol => 2,
                        CallReceiver::SameModule => 3,
                        CallReceiver::Namespace(_) => 4,
                        CallReceiver::InheritedField(_) => 5,
                        CallReceiver::Local(_) => 6,
                        CallReceiver::ArgOnly => 7,
                        CallReceiver::Constructed(_) => 8,
                        CallReceiver::ConstructedLocal(_) => 9,
                    }] += 1;
                }
                for (slot, len) in n.iter_mut().zip([
                    c.callables.len(),
                    c.call_sites.len(),
                    c.injections.len(),
                    c.imports.len(),
                    c.types.len(),
                ]) {
                    *slot += len;
                }
            }
            tracing::debug!(
                target: "mesh::calls",
                "call facts stored: {} callables, {} call sites, {} injections, {} imports, {} types",
                n[0], n[1], n[2], n[3], n[4]
            );
            tracing::debug!(
                target: "mesh::calls",
                "call sites by receiver: {} this, {} injected field, {} imported symbol, {} same module, \
                 {} namespace, {} inherited field, {} local, {} argument only",
                by_receiver[0], by_receiver[1], by_receiver[2], by_receiver[3], by_receiver[4],
                by_receiver[5], by_receiver[6], by_receiver[7]
            );
        }
        tracing::debug!(
            target: "mesh::calls",
            "calls derive: {:.1} ms (index {:.1} ms), {} files with facts ({} KiB retained, {} without call \
             sites), {} candidates, {} sites resolved ({} skipped), {} pairs, {} callables, {} calls",
            started.elapsed().as_secs_f64() * 1000.0,
            indexed.as_secs_f64() * 1000.0,
            s.files_with_facts,
            s.facts_bytes / 1024,
            s.files_pruned,
            s.candidate_files,
            s.sites_resolved,
            s.sites_skipped,
            s.resolved_pairs,
            s.callables,
            s.calls
        );
        if s.hops_capped > 0 || s.pairs_capped > 0 {
            tracing::warn!(
                target: "mesh::calls",
                "calls layer: {} lookups cut at {MAX_TYPE_HOPS} hops, {} Go interfaces unmatched past the pair cap",
                s.hops_capped, s.pairs_capped
            );
        }
        if s.sites_skipped > 0 {
            tracing::warn!(
                target: "mesh::calls",
                "calls layer: {} call sites skipped past the {MAX_DERIVED_CALL_SITES} cap",
                s.sites_skipped
            );
        }
    }
}

/// `dir` joined with a relative module specifier, `.` and `..` resolved lexically
/// (no file system access), `/`-separated.
fn join_module(dir: &str, module: &str) -> String {
    let mut parts: Vec<&str> = dir.split('/').collect();
    for seg in module.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                // Never pop the leading empty segment of an absolute path.
                if parts.len() > 1 {
                    parts.pop();
                }
            }
            other => parts.push(other),
        }
    }
    parts.join("/")
}

/// `a/b.service.ts` -> `a/b.service`; `None` for another extension.
fn strip_script_ext_str(s: &str) -> Option<&str> {
    let (base, ext) = s.rsplit_once('.')?;
    (SCRIPT_EXTENSIONS.contains(&ext) && !base.is_empty() && !base.ends_with('/')).then_some(base)
}

/// FxHash (rustc's): the derive runs after every reload over every file's facts, and
/// SipHash was most of its index time. Keys are symbol names and small integers; no
/// map of this module is iterated into an output without sorting first.
#[derive(Default, Clone, Copy)]
struct FxHasher(u64);

impl FxHasher {
    #[inline]
    fn add(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    }
}

impl std::hash::Hasher for FxHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rest) = bytes.as_chunks::<8>();
        for c in chunks {
            self.add(u64::from_le_bytes(*c));
        }
        if !rest.is_empty() {
            let mut w = [0u8; 8];
            w[..rest.len()].copy_from_slice(rest);
            self.add(u64::from_le_bytes(w));
        }
    }
    #[inline]
    fn write_u8(&mut self, n: u8) {
        self.add(u64::from(n));
    }
    #[inline]
    fn write_u32(&mut self, n: u32) {
        self.add(u64::from(n));
    }
    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.add(n);
    }
    #[inline]
    fn write_usize(&mut self, n: usize) {
        self.add(n as u64);
    }
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

type FastMap<K, V> = HashMap<K, V, std::hash::BuildHasherDefault<FxHasher>>;
type FastSet<K> = HashSet<K, std::hash::BuildHasherDefault<FxHasher>>;

/// Strongest first: an edge keeps the best confidence any of its sites had.
fn confidence_rank(c: EdgeConfidence) -> u8 {
    match c {
        EdgeConfidence::Exact => 0,
        EdgeConfidence::Heuristic => 1,
        EdgeConfidence::Ambiguous => 2,
    }
}

/// A type (or free function) by (file index, name).
type TypeKey<'g> = (usize, &'g str);

/// Source language of a file with call facts, from its extension: it picks how an
/// import is resolved and whether files of one directory see each other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lang {
    /// TypeScript / JavaScript: relative module specifiers.
    Script,
    /// Java: dotted imports, one package per directory.
    Java,
    /// Go: import paths name a directory, one package per directory.
    Go,
    /// Python: dotted or relative module imports.
    Python,
    Other,
}

fn lang_of(path: &str) -> Lang {
    match path.rsplit_once('.').map(|(_, e)| e) {
        Some(e) if SCRIPT_EXTENSIONS.contains(&e) => Lang::Script,
        Some("java") => Lang::Java,
        Some("go") => Lang::Go,
        Some("py") => Lang::Python,
        _ => Lang::Other,
    }
}

/// `a/b/c.py` -> `a/b/c`; `a/b/__init__.py` -> `a/b`; for a Java file the path
/// without its extension. `None` for any other file.
fn module_stem(path: &str, lang: Lang) -> Option<&str> {
    let (base, _) = path.rsplit_once('.')?;
    match lang {
        Lang::Java => Some(base),
        Lang::Python => Some(base.strip_suffix("/__init__").unwrap_or(base)),
        _ => None,
    }
}

/// Last path segment.
fn last_segment(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// Whether `path` ends with the `/`-separated `suffix` on a segment boundary.
fn ends_with_path(path: &str, suffix: &str) -> bool {
    path.strip_suffix(suffix)
        .is_some_and(|rest| rest.is_empty() || rest.ends_with('/'))
}

/// Number of trailing `/`-separated segments `a` and `b` share.
fn common_tail(a: &str, b: &str) -> usize {
    a.rsplit('/')
        .zip(b.rsplit('/'))
        .take_while(|(x, y)| x == y)
        .count()
}

/// Number of leading `/`-separated segments `a` and `b` share.
fn common_head(a: &str, b: &str) -> usize {
    a.split('/')
        .zip(b.split('/'))
        .take_while(|(x, y)| x == y)
        .count()
}

/// What an import binding names.
#[derive(Debug, Clone, Copy)]
enum Binding<'g> {
    /// `exported` of a workspace file (a relative specifier).
    File(usize, &'g str),
    /// `exported` of a workspace package (`@scope/name` -> `name`), matched against
    /// the package each file was indexed under: `heuristic`, `ambiguous` on a tie.
    Package(&'g str, &'g str),
    /// `exported` of a package directory (Go): `*` names the package itself.
    Dir(usize, &'g str),
}

/// `@scope/name/sub` -> `name`, `name/sub` -> `name`; `None` for a relative or
/// absolute path and a `node:` builtin.
fn package_key(module: &str) -> Option<&str> {
    if module.starts_with('.') || module.starts_with('/') || module.starts_with("node:") {
        return None;
    }
    let mut parts = module.split('/');
    let first = parts.next()?;
    let key = if first.starts_with('@') {
        parts.next()?
    } else {
        first
    };
    (!key.is_empty()).then_some(key)
}

/// The strongest confidence per target; several targets are each `ambiguous`.
fn finish(found: BTreeMap<usize, EdgeConfidence>) -> Vec<(usize, EdgeConfidence)> {
    let many = found.len() > 1;
    found
        .into_iter()
        .map(|(t, c)| (t, if many { EdgeConfidence::Ambiguous } else { c }))
        .collect()
}

fn keep_strongest(found: &mut BTreeMap<usize, EdgeConfidence>, t: usize, c: EdgeConfidence) {
    let e = found.entry(t).or_insert(c);
    if confidence_rank(c) < confidence_rank(*e) {
        *e = c;
    }
}

struct Deriver<'g> {
    graph: &'g ContractGraph,
    files: Vec<(&'g FilePath, &'g FileCallFacts)>,
    /// Global index of each file's first callable.
    offsets: Vec<usize>,
    lang: Vec<Lang>,
    /// Per file: import local name -> binding; `export * from` targets apart.
    imports: Vec<FastMap<&'g str, Binding<'g>>>,
    star_exports: Vec<Vec<usize>>,
    types: FastMap<TypeKey<'g>, &'g TypeFact>,
    /// (package, name, is_type) -> files declaring it, sorted (test files carry no
    /// call facts, see the TypeScript extractor). TypeScript only.
    package_decls: FastMap<(&'g str, &'g str, bool), Vec<usize>>,
    /// Directory of each Java / Go file (`usize::MAX` for any other file): the files of
    /// one directory form one package and see each other's declarations.
    dir_of: Vec<usize>,
    dir_files: Vec<Vec<usize>>,
    /// (directory, name, is_type) -> files of the directory declaring it, sorted.
    dir_decls: FastMap<(usize, &'g str, bool), Vec<usize>>,
    /// Per file: directories brought in by wildcard imports (Java `import a.b.*`).
    star_dirs: Vec<Vec<usize>>,
    /// (file, class) -> resolved base classes.
    bases: FastMap<TypeKey<'g>, Vec<TypeKey<'g>>>,
    /// Resolved type -> types extending or implementing it (sorted).
    subtypes: FastMap<TypeKey<'g>, Vec<TypeKey<'g>>>,
    /// (file, owner, name) -> global callable index; free functions have owner "".
    /// A Go method is filed under the file declaring its receiver type.
    methods: FastMap<(usize, &'g str, &'g str), usize>,
    /// Go: type -> its methods (global callable indices, sorted).
    methods_of: FastMap<TypeKey<'g>, Vec<usize>>,
    /// (file, class, field) -> declared type.
    injections: FastMap<(usize, &'g str, &'g str), &'g str>,
    /// `dispatch` results: an interface with thousands of implementations is
    /// walked once per method name, not once per call site.
    dispatched: std::cell::RefCell<FastMap<(TypeKey<'g>, CompactStr), Vec<usize>>>,
    /// Go interfaces dropped past [`MAX_STRUCTURAL_IMPLS`].
    dispatch_overflow: usize,
    /// Go interfaces not matched past [`MAX_STRUCTURAL_PAIRS`] of their repository.
    pairs_capped: usize,
    /// Lookups cut at [`MAX_TYPE_HOPS`].
    hops_capped: std::cell::Cell<usize>,
    /// Go: global indices of the callables that call through a field of their type.
    field_users: FastSet<usize>,
}

/// The one candidate closest to `importer` (most leading path segments shared); `None`
/// when there is no candidate or the best is a tie.
fn pick_closest<'a>(
    importer: &str,
    candidates: impl Iterator<Item = (usize, &'a str)>,
) -> Option<usize> {
    let mut best: Option<(usize, usize)> = None;
    let mut tie = false;
    for (id, path) in candidates {
        let score = common_head(importer, path);
        match best {
            Some((s, _)) if score < s => {}
            Some((s, _)) if score == s => tie = true,
            _ => {
                best = Some((score, id));
                tie = false;
            }
        }
    }
    best.filter(|_| !tie).map(|(_, id)| id)
}

impl<'g> Deriver<'g> {
    fn new(graph: &'g ContractGraph) -> Self {
        let files: Vec<_> = graph.call_facts.iter().collect();
        let mut offsets = Vec::with_capacity(files.len());
        let mut total = 0;
        for (_, f) in &files {
            offsets.push(total);
            total += f.facts.callables.len();
        }
        let n = files.len();
        let mut d = Self {
            graph,
            files,
            offsets,
            lang: Vec::new(),
            imports: Vec::new(),
            star_exports: Vec::new(),
            types: FastMap::default(),
            package_decls: FastMap::default(),
            dir_of: vec![usize::MAX; n],
            dir_files: Vec::new(),
            dir_decls: FastMap::default(),
            star_dirs: vec![Vec::new(); n],
            bases: FastMap::default(),
            subtypes: FastMap::default(),
            methods: FastMap::default(),
            methods_of: FastMap::default(),
            injections: FastMap::default(),
            dispatched: std::cell::RefCell::default(),
            dispatch_overflow: 0,
            pairs_capped: 0,
            hops_capped: std::cell::Cell::new(0),
            field_users: FastSet::default(),
        };
        d.index();
        d
    }

    fn index(&mut self) {
        // Module path (`/`-separated, no extension) -> file; a file wins over a
        // directory index. Strings, not `Path`s: `Path` hashes component by component.
        let slashed: Vec<Option<String>> = self
            .files
            .iter()
            .map(|(p, _)| p.to_str().map(|s| s.replace('\\', "/")))
            .collect();
        self.lang = slashed
            .iter()
            .map(|s| s.as_deref().map_or(Lang::Other, lang_of))
            .collect();
        let langs = self.lang.clone();
        let mut by_module: FastMap<&str, usize> = FastMap::default();
        for (i, s) in slashed.iter().enumerate() {
            if let Some(stem) = s.as_deref().and_then(strip_script_ext_str) {
                by_module.entry(stem).or_insert(i);
            }
        }
        for (i, s) in slashed.iter().enumerate() {
            if let Some(dir) = s.as_deref().and_then(|s| {
                let (dir, file) = s.rsplit_once('/')?;
                let stem = strip_script_ext_str(file)?;
                (stem == "index").then_some(dir)
            }) {
                by_module.entry(dir).or_insert(i);
            }
        }
        let resolve = |importer: usize, module: &str| -> Option<usize> {
            if !module.starts_with('.') {
                return None;
            }
            let (dir, _) = slashed[importer].as_deref()?.rsplit_once('/')?;
            let joined = join_module(dir, module);
            by_module
                .get(joined.as_str())
                .copied()
                .or_else(|| strip_script_ext_str(&joined).and_then(|s| by_module.get(s).copied()))
        };

        // Java / Python module files by the last segment of their module path (a
        // Python `__init__.py` by its directory), Java / Go directories by name.
        let mut stems: Vec<Option<&str>> = vec![None; slashed.len()];
        let mut by_stem: FastMap<&str, Vec<usize>> = FastMap::default();
        let mut dir_ids: FastMap<&str, usize> = FastMap::default();
        let mut dir_paths: Vec<&str> = Vec::new();
        let mut dirs_by_name: FastMap<&str, Vec<usize>> = FastMap::default();
        let mut dir_files: Vec<Vec<usize>> = Vec::new();
        for (i, s) in slashed.iter().enumerate() {
            let Some(s) = s.as_deref() else { continue };
            let lang = self.lang[i];
            if matches!(lang, Lang::Java | Lang::Python) {
                if let Some(stem) = module_stem(s, lang) {
                    stems[i] = Some(stem);
                    by_stem.entry(last_segment(stem)).or_default().push(i);
                }
            }
            if matches!(lang, Lang::Java | Lang::Go) {
                if let Some((dir, _)) = s.rsplit_once('/') {
                    let d = *dir_ids.entry(dir).or_insert_with(|| {
                        dir_paths.push(dir);
                        dir_files.push(Vec::new());
                        dirs_by_name
                            .entry(last_segment(dir))
                            .or_default()
                            .push(dir_paths.len() - 1);
                        dir_paths.len() - 1
                    });
                    dir_files[d].push(i);
                    self.dir_of[i] = d;
                }
            }
        }
        // The module file `suffix` (`a/b/c`) names, closest to the importer.
        let module_file = |importer: usize, lang: Lang, suffix: &str| -> Option<usize> {
            let cands = by_stem.get(last_segment(suffix))?;
            pick_closest(
                slashed[importer].as_deref()?,
                cands.iter().filter_map(|&c| {
                    let stem = stems[c]?;
                    (langs[c] == lang && ends_with_path(stem, suffix)).then_some((c, stem))
                }),
            )
        };
        // The directory whose path ends with `suffix` (`a/b`), closest to the importer.
        let package_dir = |importer: usize, suffix: &str| -> Option<usize> {
            let cands = dirs_by_name.get(last_segment(suffix))?;
            pick_closest(
                slashed[importer].as_deref()?,
                cands
                    .iter()
                    .filter(|&&d| ends_with_path(dir_paths[d], suffix))
                    .map(|&d| (d, dir_paths[d])),
            )
        };
        // A Go import path names the directory sharing the longest tail with it; one
        // segment is a standard-library package, never a workspace directory.
        let go_dir = |importer: usize, path: &str| -> Option<usize> {
            let (_, last) = path.rsplit_once('/')?;
            let cands = dirs_by_name.get(last)?;
            let best = cands
                .iter()
                .map(|&d| common_tail(dir_paths[d], path))
                .max()?;
            // `net/http`, `encoding/json`: without a host the match must be a long one.
            if best < 2 && !path.split('/').next().is_some_and(|h| h.contains('.')) {
                return None;
            }
            pick_closest(
                slashed[importer].as_deref()?,
                cands
                    .iter()
                    .filter(|&&d| common_tail(dir_paths[d], path) == best)
                    .map(|&d| (d, dir_paths[d])),
            )
        };
        // A Python module (relative: leading dots; absolute: matched by path suffix).
        let py_module = |importer: usize, module: &str, sub: Option<&str>| -> Option<usize> {
            let dots = module.bytes().take_while(|&b| b == b'.').count();
            let mut path = module[dots..].replace('.', "/");
            if let Some(sub) = sub {
                if !path.is_empty() {
                    path.push('/');
                }
                path.push_str(sub);
            }
            if dots == 0 {
                return module_file(importer, Lang::Python, &path);
            }
            // `.x` is a sibling of the importer, `..x` one directory up.
            let mut dir = slashed[importer].as_deref()?.rsplit_once('/')?.0;
            for _ in 1..dots {
                dir = dir.rsplit_once('/')?.0;
            }
            let wanted = if path.is_empty() {
                dir.to_string()
            } else {
                format!("{dir}/{path}")
            };
            by_stem
                .get(last_segment(&wanted))?
                .iter()
                .copied()
                .find(|&c| langs[c] == Lang::Python && stems[c] == Some(wanted.as_str()))
        };

        for (i, (_, f)) in self.files.iter().enumerate() {
            let mut map = FastMap::default();
            let mut stars = Vec::new();
            for imp in &f.facts.imports {
                let binding = match self.lang[i] {
                    Lang::Java => {
                        let as_path = imp.module.replace('.', "/");
                        if imp.local == "*" {
                            if let Some(d) = package_dir(i, &as_path) {
                                self.star_dirs[i].push(d);
                            }
                            continue;
                        }
                        // `a.b.C` is the file `a/b/C`; `a.b.Outer.Inner` a type of `a/b/Outer`.
                        let file =
                            module_file(i, Lang::Java, &format!("{as_path}/{}", imp.exported))
                                .or_else(|| module_file(i, Lang::Java, &as_path));
                        match file {
                            Some(t) => Binding::File(t, imp.exported.as_str()),
                            None => continue,
                        }
                    }
                    Lang::Go => match go_dir(i, &imp.module) {
                        Some(d) => Binding::Dir(d, "*"),
                        None => continue,
                    },
                    Lang::Python => {
                        let exported = imp.exported.as_str();
                        // `from pkg import mod` names a module when `pkg/mod` is one.
                        let sub = (exported != "*")
                            .then(|| py_module(i, &imp.module, Some(exported)))
                            .flatten();
                        match (sub, py_module(i, &imp.module, None)) {
                            (Some(m), _) => Binding::File(m, "*"),
                            (None, Some(m)) => Binding::File(m, exported),
                            (None, None) => continue,
                        }
                    }
                    _ => match resolve(i, &imp.module) {
                        Some(target) => Binding::File(target, imp.exported.as_str()),
                        None => match package_key(&imp.module) {
                            Some(pkg) => Binding::Package(pkg, imp.exported.as_str()),
                            None => continue,
                        },
                    },
                };
                match (imp.local == "*", binding) {
                    (true, Binding::File(target, _)) => stars.push(target),
                    (true, _) => {}
                    (false, b) => {
                        map.entry(imp.local.as_str()).or_insert(b);
                    }
                }
            }
            stars.sort_unstable();
            stars.dedup();
            self.star_dirs[i].sort_unstable();
            self.star_dirs[i].dedup();
            self.imports.push(map);
            self.star_exports.push(stars);
            for t in &f.facts.types {
                self.types.entry((i, t.name.as_str())).or_insert(t);
                if self.lang[i] == Lang::Script {
                    self.package_decls
                        .entry((f.package.as_str(), t.name.as_str(), true))
                        .or_default()
                        .push(i);
                }
                if self.dir_of[i] != usize::MAX {
                    self.dir_decls
                        .entry((self.dir_of[i], t.name.as_str(), true))
                        .or_default()
                        .push(i);
                }
            }
            for c in &f.facts.callables {
                if c.owner.is_some() {
                    continue;
                }
                if self.lang[i] == Lang::Script {
                    self.package_decls
                        .entry((f.package.as_str(), c.name.as_str(), false))
                        .or_default()
                        .push(i);
                }
                if self.dir_of[i] != usize::MAX {
                    self.dir_decls
                        .entry((self.dir_of[i], c.name.as_str(), false))
                        .or_default()
                        .push(i);
                }
            }
            for inj in &f.facts.injections {
                self.injections
                    .entry((i, inj.class.as_str(), inj.field.as_str()))
                    .or_insert(inj.declared_type.as_str());
            }
        }
        self.dir_files = dir_files;
        for v in self
            .package_decls
            .values_mut()
            .chain(self.dir_decls.values_mut())
        {
            v.sort_unstable();
            v.dedup();
        }
        // Methods, after the type declarations: a Go method is filed under the file
        // declaring its receiver type, which may be another file of the package.
        for (i, (_, f)) in self.files.iter().enumerate() {
            for (k, c) in f.facts.callables.iter().enumerate() {
                let owner = c.owner.as_deref().unwrap_or("");
                let global = self.offsets[i] + k;
                let at = if self.lang[i] == Lang::Go && !owner.is_empty() {
                    self.owner_file(i, owner)
                } else {
                    i
                };
                self.methods
                    .entry((at, owner, c.name.as_str()))
                    .or_insert(global);
                if self.lang[i] == Lang::Go && !owner.is_empty() {
                    self.methods_of.entry((at, owner)).or_default().push(global);
                }
            }
        }
        for v in self.methods_of.values_mut() {
            v.sort_unstable();
            v.dedup();
        }
        // Go: the callables that call through a field of their type, found once per
        // file (`constructed_methods` asks per method of a type).
        for (i, (_, f)) in self.files.iter().enumerate() {
            if self.lang[i] != Lang::Go {
                continue;
            }
            for site in &f.facts.call_sites {
                if matches!(site.receiver, CallReceiver::InjectedField(_)) {
                    self.field_users
                        .insert(self.offsets[i] + site.caller as usize);
                }
            }
        }

        let mut bases: FastMap<TypeKey<'g>, Vec<TypeKey<'g>>> = FastMap::default();
        let mut subtypes: FastMap<TypeKey<'g>, Vec<TypeKey<'g>>> = FastMap::default();
        for (i, (_, f)) in self.files.iter().enumerate() {
            for t in &f.facts.types {
                let me = (i, t.name.as_str());
                for base in &t.extends {
                    for (b, _) in self.resolve_type(i, base) {
                        bases.entry(me).or_default().push(b);
                        subtypes.entry(b).or_default().push(me);
                    }
                }
                for iface in &t.implements {
                    for (b, _) in self.resolve_type(i, iface) {
                        subtypes.entry(b).or_default().push(me);
                    }
                }
            }
        }
        self.bases = bases;
        self.structural_impls(&mut subtypes);
        for v in subtypes.values_mut().chain(self.bases.values_mut()) {
            v.sort_unstable();
            v.dedup();
        }
        self.subtypes = subtypes;
    }

    /// Go: a struct implements an interface when its methods (own and promoted from
    /// embedded types) include every method of the interface. Only the interfaces a
    /// struct field is declared with are matched. More than [`MAX_STRUCTURAL_IMPLS`]
    /// implementations drop the interface (counted).
    fn structural_impls(&mut self, subtypes: &mut FastMap<TypeKey<'g>, Vec<TypeKey<'g>>>) {
        let mut ifaces: BTreeSet<TypeKey<'g>> = BTreeSet::new();
        for (i, (_, f)) in self.files.iter().enumerate() {
            if self.lang[i] != Lang::Go {
                continue;
            }
            for inj in &f.facts.injections {
                for (k, _) in self.resolve_type(i, inj.declared_type.as_str()) {
                    if self
                        .types
                        .get(&k)
                        .is_some_and(|t| t.kind == TypeFactKind::Interface)
                    {
                        ifaces.insert(k);
                    }
                }
            }
        }
        if ifaces.is_empty() {
            return;
        }
        // Method name -> struct types having it (own methods; promoted ones are
        // found by the superset test, which follows embedding).
        let mut method_types: FastMap<&'g str, Vec<TypeKey<'g>>> = FastMap::default();
        for (&t, globals) in &self.methods_of {
            if self.types.get(&t).map(|f| f.kind) != Some(TypeFactKind::Class) {
                continue;
            }
            for &g in globals {
                let (_, c) = self.callable(g);
                method_types.entry(c.name.as_str()).or_default().push(t);
            }
        }
        for v in method_types.values_mut() {
            v.sort_unstable();
            v.dedup();
        }
        let mut sets: FastMap<TypeKey<'g>, Rc<BTreeSet<&'g str>>> = FastMap::default();
        let mut dropped = 0;
        let mut capped = 0;
        // (interface, candidate struct) pairs tested so far, per repository.
        let mut spent: BTreeMap<RepoId, usize> = BTreeMap::new();
        let cap = match self.graph.structural_pair_budget {
            0 => MAX_STRUCTURAL_PAIRS,
            n => n,
        };
        for iface in ifaces {
            let want = self.method_set(iface, &mut sets);
            let Some(rarest) = want
                .iter()
                .min_by_key(|m| method_types.get(*m).map_or(0, Vec::len))
            else {
                continue;
            };
            let candidates = method_types.get(rarest).map_or(&[][..], Vec::as_slice);
            let used = spent.entry(self.files[iface.0].1.repo_id).or_default();
            if *used + candidates.len() > cap {
                capped += 1;
                continue;
            }
            *used += candidates.len();
            let mut found = Vec::new();
            for &t in candidates {
                let have = self.method_set(t, &mut sets);
                if want.iter().all(|m| have.contains(m)) {
                    found.push(t);
                }
            }
            if found.len() > MAX_STRUCTURAL_IMPLS {
                dropped += 1;
                continue;
            }
            subtypes.entry(iface).or_default().extend(found);
        }
        self.dispatch_overflow = dropped;
        self.pairs_capped = capped;
    }

    /// Method names of `t`: an interface's declared ones and a struct's own, plus those
    /// of its embedded types (`bases`), bounded by [`MAX_TYPE_HOPS`] (counted).
    fn method_set(
        &self,
        t: TypeKey<'g>,
        cache: &mut FastMap<TypeKey<'g>, Rc<BTreeSet<&'g str>>>,
    ) -> Rc<BTreeSet<&'g str>> {
        if let Some(hit) = cache.get(&t) {
            return Rc::clone(hit);
        }
        let mut out = BTreeSet::new();
        let mut stack = vec![t];
        let mut seen = FastSet::default();
        let mut truncated = false;
        while let Some(c) = stack.pop() {
            if seen.len() > MAX_TYPE_HOPS {
                truncated |= !seen.contains(&c);
                continue;
            }
            if !seen.insert(c) {
                continue;
            }
            if let Some(fact) = self.types.get(&c) {
                out.extend(fact.methods.iter().map(CompactStr::as_str));
            }
            if let Some(globals) = self.methods_of.get(&c) {
                out.extend(globals.iter().map(|&g| self.callable(g).1.name.as_str()));
            }
            if let Some(bs) = self.bases.get(&c) {
                stack.extend(bs.iter().copied());
            }
        }
        self.note_hops(truncated);
        let out = Rc::new(out);
        cache.insert(t, Rc::clone(&out));
        out
    }

    /// The file declaring class `owner` as seen from `file`: the file itself, or for a
    /// Java / Go package the sibling declaring it (a Go method may sit in another file
    /// than its receiver type).
    fn owner_file(&self, file: usize, owner: &str) -> usize {
        if self.types.contains_key(&(file, owner)) {
            return file;
        }
        match self.dir_of[file] {
            usize::MAX => file,
            d => self
                .dir_decls
                .get(&(d, owner, true))
                .and_then(|v| v.first().copied())
                .unwrap_or(file),
        }
    }

    /// Declarations of the package `file` belongs to (Java / Go: its own directory,
    /// else the directories of its wildcard imports) named `name`.
    fn scope_candidates(
        &self,
        file: usize,
        name: &'g str,
        is_type: bool,
    ) -> Vec<(TypeKey<'g>, EdgeConfidence)> {
        let d = self.dir_of[file];
        if d == usize::MAX {
            return Vec::new();
        }
        let mut files: Vec<usize> = Vec::new();
        for dir in std::iter::once(d).chain(self.star_dirs[file].iter().copied()) {
            if let Some(v) = self.dir_decls.get(&(dir, name, is_type)) {
                files.extend(v.iter().copied());
            }
            // The own package shadows wildcard imports.
            if !files.is_empty() {
                break;
            }
        }
        files.sort_unstable();
        files.dedup();
        let confidence = if files.len() > 1 {
            EdgeConfidence::Ambiguous
        } else {
            EdgeConfidence::Exact
        };
        files.into_iter().map(|f| ((f, name), confidence)).collect()
    }

    fn declared(&self, f: usize, n: &str, is_type: bool) -> bool {
        if is_type {
            self.types.contains_key(&(f, n))
        } else {
            self.methods.contains_key(&(f, "", n))
        }
    }

    /// The files of `pkg` declaring `name`: one is `heuristic`, several `ambiguous`.
    fn package_candidates(
        &self,
        pkg: &str,
        name: &'g str,
        is_type: bool,
    ) -> Vec<(TypeKey<'g>, EdgeConfidence)> {
        let files = self
            .package_decls
            .get(&(pkg, name, is_type))
            .map_or(&[][..], Vec::as_slice);
        let confidence = if files.len() > 1 {
            EdgeConfidence::Ambiguous
        } else {
            EdgeConfidence::Heuristic
        };
        files.iter().map(|&f| ((f, name), confidence)).collect()
    }

    /// Where `name`, as written in file `file`, is declared: through an import
    /// binding (re-exports of relative modules followed, `exact`; a workspace
    /// package matched by name, see [`Binding::Package`]), else the file itself, else
    /// the package it belongs to (Java, Go). `ns.T` names `T` of the module or package
    /// imported as `ns`.
    fn resolve_export(
        &self,
        file: usize,
        name: &'g str,
        is_type: bool,
    ) -> Vec<(TypeKey<'g>, EdgeConfidence)> {
        if let Some((ns, rest)) = name.split_once('.') {
            return self.resolve_qualified(file, ns, rest, is_type);
        }
        let start = match self.imports.get(file).and_then(|m| m.get(name)) {
            // A namespace import names a module, not a symbol.
            Some(&Binding::File(_, "*")) | Some(&Binding::Dir(..)) => return Vec::new(),
            Some(&Binding::File(f, exported)) => (f, exported),
            Some(&Binding::Package(pkg, exported)) => {
                return self.package_candidates(pkg, exported, is_type)
            }
            None if self.declared(file, name, is_type) => {
                return vec![((file, name), EdgeConfidence::Exact)]
            }
            None => return self.scope_candidates(file, name, is_type),
        };
        self.follow(start, is_type)
    }

    /// `name` exported by file `start.0` as `start.1`, through re-exports.
    fn follow(&self, start: TypeKey<'g>, is_type: bool) -> Vec<(TypeKey<'g>, EdgeConfidence)> {
        let mut queue = VecDeque::from([start]);
        let mut seen: FastSet<TypeKey<'g>> = FastSet::default();
        let mut truncated = false;
        while let Some((f, n)) = queue.pop_front() {
            if seen.len() > MAX_TYPE_HOPS {
                truncated |= !seen.contains(&(f, n));
                continue;
            }
            if !seen.insert((f, n)) {
                continue;
            }
            if self.declared(f, n, is_type) {
                return vec![((f, n), EdgeConfidence::Exact)];
            }
            match self.imports.get(f).and_then(|m| m.get(n)) {
                Some(&Binding::File(g, exported)) if exported != "*" => {
                    queue.push_back((g, exported))
                }
                Some(&Binding::Package(pkg, exported)) => {
                    return self.package_candidates(pkg, exported, is_type)
                }
                _ => {}
            }
            for &g in self.star_exports.get(f).map_or(&[][..], Vec::as_slice) {
                queue.push_back((g, n));
            }
        }
        self.note_hops(truncated);
        Vec::new()
    }

    /// `ns.name`: `name` declared by the module (Python) or package (Go) `ns` names.
    fn resolve_qualified(
        &self,
        file: usize,
        ns: &'g str,
        name: &'g str,
        is_type: bool,
    ) -> Vec<(TypeKey<'g>, EdgeConfidence)> {
        match self.imports.get(file).and_then(|m| m.get(ns)) {
            Some(&Binding::File(f, "*")) => self.follow((f, name), is_type),
            Some(&Binding::Dir(d, "*")) => {
                let found: Vec<usize> = self.dir_files[d]
                    .iter()
                    .copied()
                    .filter(|&f| self.declared(f, name, is_type))
                    .collect();
                let confidence = if found.len() > 1 {
                    EdgeConfidence::Ambiguous
                } else {
                    EdgeConfidence::Exact
                };
                found.into_iter().map(|f| ((f, name), confidence)).collect()
            }
            _ => Vec::new(),
        }
    }

    fn resolve_type(&self, file: usize, name: &'g str) -> Vec<(TypeKey<'g>, EdgeConfidence)> {
        self.resolve_export(file, name, true)
    }

    /// Counts one lookup cut at [`MAX_TYPE_HOPS`] (`CallStats::hops_capped`).
    fn note_hops(&self, truncated: bool) {
        if truncated {
            self.hops_capped.set(self.hops_capped.get() + 1);
        }
    }

    /// Method `m` of class `class` or of its nearest base class declaring it.
    fn find_method(&self, class: TypeKey<'g>, m: &str) -> Option<usize> {
        let mut stack = vec![class];
        let mut seen = FastSet::default();
        let mut truncated = false;
        while let Some(c) = stack.pop() {
            if seen.len() > MAX_TYPE_HOPS {
                truncated |= !seen.contains(&c);
                continue;
            }
            if !seen.insert(c) {
                continue;
            }
            if let Some(&idx) = self.methods.get(&(c.0, c.1, m)) {
                return Some(idx);
            }
            if let Some(bs) = self.bases.get(&c) {
                // Reverse so the first base is looked at first.
                stack.extend(bs.iter().rev().copied());
            }
        }
        self.note_hops(truncated);
        None
    }

    /// The type a field of `class` is injected as, from the class or a base class.
    fn field_type(&self, class: TypeKey<'g>, field: &str) -> Option<(usize, &'g str)> {
        let mut stack = vec![class];
        let mut seen = FastSet::default();
        let mut truncated = false;
        while let Some(c) = stack.pop() {
            if seen.len() > MAX_TYPE_HOPS {
                truncated |= !seen.contains(&c);
                continue;
            }
            if !seen.insert(c) {
                continue;
            }
            if let Some(&t) = self.injections.get(&(c.0, c.1, field)) {
                return Some((c.0, t));
            }
            if let Some(bs) = self.bases.get(&c) {
                stack.extend(bs.iter().rev().copied());
            }
        }
        self.note_hops(truncated);
        None
    }

    /// Callables `m` a call on a value of type `t` can reach: the class's own
    /// method, or for an interface / abstract class every implementation's.
    fn dispatch(&self, t: TypeKey<'g>, m: &str) -> Vec<usize> {
        let key = (t, CompactStr::new(m));
        if let Some(hit) = self.dispatched.borrow().get(&key) {
            return hit.clone();
        }
        let out = self.dispatch_uncached(t, m);
        self.dispatched.borrow_mut().insert(key, out.clone());
        out
    }

    fn dispatch_uncached(&self, t: TypeKey<'g>, m: &str) -> Vec<usize> {
        let kind = self.types.get(&t).map(|f| f.kind);
        if kind == Some(TypeFactKind::Class) {
            return self.find_method(t, m).into_iter().collect();
        }
        let mut out = BTreeSet::new();
        let mut queue = VecDeque::from([t]);
        let mut seen = FastSet::default();
        while let Some(c) = queue.pop_front() {
            if !seen.insert(c) {
                continue;
            }
            let concrete = self.types.get(&c).map(|f| f.kind) == Some(TypeFactKind::Class);
            if concrete {
                if let Some(idx) = self.find_method(c, m) {
                    out.insert(idx);
                }
            }
            if let Some(subs) = self.subtypes.get(&c) {
                queue.extend(subs.iter().copied());
            }
        }
        if out.is_empty() && kind == Some(TypeFactKind::Abstract) {
            out.extend(self.find_method(t, m));
        }
        out.into_iter().collect()
    }

    /// The targets of one call site, with their confidence and the rule used.
    fn resolve_site(
        &self,
        file: usize,
        owner: Option<&'g str>,
        callee: &'g str,
        receiver: &'g CallReceiver,
    ) -> (Vec<(usize, EdgeConfidence)>, &'static str) {
        let mut found = BTreeMap::new();
        let via = match receiver {
            CallReceiver::This => {
                let class = owner.map(|o| (self.owner_file(file, o), o));
                if let Some(t) = class.and_then(|c| self.find_method(c, callee)) {
                    found.insert(t, EdgeConfidence::Exact);
                }
                "this"
            }
            CallReceiver::InjectedField(field) | CallReceiver::InheritedField(field) => {
                let guessed = matches!(receiver, CallReceiver::InheritedField(_));
                let class = owner.map(|o| (self.owner_file(file, o), o));
                if let Some((decl_file, t)) = class.and_then(|c| self.field_type(c, field)) {
                    for (ty, c) in self.resolve_type(decl_file, t) {
                        let impls = self.dispatch(ty, callee);
                        let c = if impls.len() > 1 {
                            EdgeConfidence::Ambiguous
                        } else if guessed && c == EdgeConfidence::Exact {
                            // The identifier was only assumed to name the base class's field.
                            EdgeConfidence::Heuristic
                        } else {
                            c
                        };
                        for target in impls {
                            keep_strongest(&mut found, target, c);
                        }
                    }
                }
                if guessed {
                    "inherited_field"
                } else {
                    "injected_field"
                }
            }
            CallReceiver::ImportedSymbol => {
                if self.imports[file].contains_key(callee) {
                    for ((f2, name), c) in self.resolve_export(file, callee, false) {
                        if let Some(&t) = self.methods.get(&(f2, "", name)) {
                            keep_strongest(&mut found, t, c);
                        }
                    }
                }
                "imported_function"
            }
            CallReceiver::SameModule => {
                if let Some(&t) = self.methods.get(&(file, "", callee)) {
                    found.insert(t, EdgeConfidence::Exact);
                } else {
                    // Go: a function of another file of the package.
                    for ((f2, name), c) in self.scope_candidates(file, callee, false) {
                        if let Some(&t) = self.methods.get(&(f2, "", name)) {
                            keep_strongest(&mut found, t, c);
                        }
                    }
                }
                "same_module"
            }
            // A `Local` site on a name that binds a workspace module (the rule named a module the
            // file imports) still resolves as that module's function; the rules add to it.
            CallReceiver::Namespace(ns) | CallReceiver::Local(ns) => {
                for ((f2, name), c) in self.resolve_qualified(file, ns.as_str(), callee, false) {
                    if let Some(&t) = self.methods.get(&(f2, "", name)) {
                        keep_strongest(&mut found, t, c);
                    }
                }
                "namespace"
            }
            // The injected-field arm without the field lookup: the type is named at the call.
            CallReceiver::Constructed(t) | CallReceiver::ConstructedLocal(t) => {
                let local = matches!(receiver, CallReceiver::ConstructedLocal(_));
                // `Cls(..)` builds exactly `Cls`: its own method or an inherited one, never a
                // subclass override (`dispatch` would fan out from an abstract base).
                for (ty, c) in self.resolve_type(file, t.as_str()) {
                    if let Some(target) = self.find_method(ty, callee) {
                        let c = if local && c == EdgeConfidence::Exact {
                            EdgeConfidence::Heuristic
                        } else {
                            c
                        };
                        keep_strongest(&mut found, target, c);
                    }
                }
                "constructed"
            }
            // Read only by argument-form dispatch rules (`calls/declared.rs`).
            CallReceiver::ArgOnly => "arg_only",
        };
        (finish(found), via)
    }

    /// Global callable index -> (file, callable).
    fn callable(&self, global: usize) -> (usize, &'g CallableFact) {
        let file = self.offsets.partition_point(|&o| o <= global) - 1;
        let (_, f) = self.files[file];
        (file, &f.facts.callables[global - self.offsets[file]])
    }

    /// Smallest callable of `file` containing `line`.
    fn enclosing(&self, file: usize, line: usize) -> Option<usize> {
        let (_, f) = self.files[file];
        f.facts
            .callables
            .iter()
            .enumerate()
            .filter(|(_, c)| (c.line_start as usize) <= line && line <= c.line_end as usize)
            .min_by_key(|(k, c)| (c.line_end - c.line_start, *k))
            .map(|(k, _)| self.offsets[file] + k)
    }

    /// Go: a client is built in the constructor `NewT` of the struct `T` that holds it
    /// (`&T{writer: &kafka.Writer{Topic: "t"}}`), and `T`'s methods use it. When the
    /// topic site lies in such a constructor, the methods of `T` that call through one
    /// of their fields are the entry (or producer) callables too. Anything not named
    /// `New<Type>` with that type in the package anchors on its own callable only.
    fn constructed_methods(&self, file: usize, callable: usize) -> Vec<usize> {
        let d = self.dir_of[file];
        if self.lang[file] != Lang::Go || d == usize::MAX {
            return Vec::new();
        }
        let (_, c) = self.callable(callable);
        if c.owner.is_some() {
            return Vec::new();
        }
        let Some(rest) = c
            .name
            .strip_prefix("New")
            .or_else(|| c.name.strip_prefix("new"))
            .filter(|r| !r.is_empty())
        else {
            return Vec::new();
        };
        let mut lowered = rest.to_string();
        if let Some(first) = lowered.get_mut(..1) {
            first.make_ascii_lowercase();
        }
        for ty in [rest, lowered.as_str()] {
            let Some(&at) = self
                .dir_decls
                .get(&(d, ty, true))
                .and_then(|files| files.first())
            else {
                continue;
            };
            let Some(methods) = self.methods_of.get(&(at, ty)) else {
                continue;
            };
            return methods
                .iter()
                .copied()
                .filter(|&m| self.uses_fields(m))
                .collect();
        }
        Vec::new()
    }

    /// The `execute` / `handle` methods declared inside the lines `start..=end` of `file`: the
    /// entry callables of a handler declared on its class (NestJS CQRS `@CommandHandler`,
    /// `@EventsHandler`, `@QueryHandler`), whose decorator lies on no method.
    fn handler_methods(&self, file: usize, start: usize, end: usize) -> Vec<usize> {
        let (_, f) = self.files[file];
        f.facts
            .callables
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                c.owner.is_some()
                    && (c.name == "execute" || c.name == "handle")
                    && start <= c.line_start as usize
                    && c.line_end as usize <= end
            })
            .map(|(k, _)| self.offsets[file] + k)
            .collect()
    }

    /// Whether the callable makes a call through a field of its type.
    fn uses_fields(&self, global: usize) -> bool {
        self.field_users.contains(&global)
    }

    /// The derived layer and the files (Java, Go, Python) off every entry -> producer
    /// path that still hold call sites, for the caller to prune.
    fn run(self) -> (DerivedCalls, Vec<FilePath>) {
        let n = self.files.len();
        let mut stats = CallStats {
            files_with_facts: n,
            ..CallStats::default()
        };
        if n == 0 {
            return (DerivedCalls::default(), Vec::new());
        }

        // Entry and producer nodes of each file.
        let producer_ids: FastSet<NodeId> = self
            .graph
            .topic_producers
            .values()
            .flatten()
            .copied()
            .collect();
        let consumer_ids: FastSet<NodeId> = self
            .graph
            .topic_consumers
            .values()
            .flatten()
            .copied()
            .collect();
        // (line, node) of each entry and producer site, per file.
        let mut entry_lines: Vec<Vec<(usize, NodeId)>> = vec![Vec::new(); n];
        let mut producer_lines: Vec<Vec<(usize, NodeId)>> = vec![Vec::new(); n];
        for (i, (path, _)) in self.files.iter().enumerate() {
            for id in self.graph.get_nodes_for_file(path) {
                let Some(node) = self.graph.nodes.get(id) else {
                    continue;
                };
                if producer_ids.contains(id) {
                    producer_lines[i].push((node.line_start, *id));
                }
                // Entries: consumers, HTTP routes, inbound gRPC handlers and scheduled methods.
                if consumer_ids.contains(id) || node.kind.is_entry_site() {
                    entry_lines[i].push((node.line_start, *id));
                }
            }
        }

        // Callables the project declares as entries and sinks, and the files holding them.
        let marked = self.marked_callables();
        let mut mark_entry_file = vec![false; n];
        let mut mark_sink_file = vec![false; n];
        for &g in marked.entries.keys() {
            mark_entry_file[self.callable(g).0] = true;
        }
        for &g in marked.sinks.keys() {
            mark_sink_file[self.callable(g).0] = true;
        }

        // 1. File-level pruning over imports and implementation links. The files of a
        // Java / Go package see each other: one hub node per directory (`n + dir`)
        // links them without a quadratic edge list.
        let hubs = self.dir_files.len();
        let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n + hubs];
        for (d, members) in self.dir_files.iter().enumerate() {
            adj[n + d] = members.clone();
        }
        for (i, map) in self.imports.iter().enumerate() {
            if self.dir_of[i] != usize::MAX {
                adj[i].push(n + self.dir_of[i]);
            }
            adj[i].extend(self.star_dirs[i].iter().map(|d| n + d));
            for b in map.values() {
                match *b {
                    Binding::File(f, _) => adj[i].push(f),
                    Binding::Dir(d, _) => adj[i].push(n + d),
                    Binding::Package(pkg, name) => {
                        for is_type in [true, false] {
                            adj[i].extend(
                                self.package_candidates(pkg, name, is_type)
                                    .into_iter()
                                    .map(|((f, _), _)| f),
                            );
                        }
                    }
                }
            }
            adj[i].extend(self.star_exports[i].iter().copied());
        }
        for (base, subs) in &self.subtypes {
            adj[base.0].extend(subs.iter().map(|s| s.0));
        }
        // Declared dispatch links the files like an import does: without them the files on
        // both sides of a dynamic dispatch would be pruned before resolution.
        let declared = self.declared_edges();
        for e in &declared.edges {
            adj[self.callable(e.caller).0].push(self.callable(e.target).0);
        }
        let mut radj: Vec<Vec<usize>> = vec![Vec::new(); n + hubs];
        for (i, out) in adj.iter_mut().enumerate() {
            out.sort_unstable();
            out.dedup();
            for &j in out.iter() {
                radj[j].push(i);
            }
        }
        let fwd_files = bfs(
            (0..n).filter(|&i| !entry_lines[i].is_empty() || mark_entry_file[i]),
            &adj,
            n + hubs,
        );
        // The target of a declared edge ends a path like a sink mark does (its file seeds the backward walk).
        let mut declared_target_file = vec![false; n];
        for e in &declared.edges {
            declared_target_file[self.callable(e.target).0] = true;
        }
        let bwd_files = bfs(
            (0..n).filter(|&i| {
                !producer_lines[i].is_empty() || mark_sink_file[i] || declared_target_file[i]
            }),
            &radj,
            n + hubs,
        );
        let candidate: Vec<bool> = (0..n).map(|i| fwd_files[i] && bwd_files[i]).collect();
        stats.candidate_files = candidate.iter().filter(|&&c| c).count();
        drop((adj, radj, fwd_files, bwd_files));

        // Files to prune after this derive, files whose pruned sites are needed again.
        let mut off_path: Vec<FilePath> = Vec::new();
        let mut missing_sites: Vec<FilePath> = Vec::new();
        for (i, (path, f)) in self.files.iter().enumerate() {
            if matches!(self.lang[i], Lang::Script | Lang::Other) {
                continue;
            }
            if !candidate[i] {
                // A file with `Local` sites is never pruned: they are what links it to its
                // dispatch targets, and only the sites of a candidate file are re-extracted.
                if self.graph.holds_local_sites(f) {
                    stats.local_files_kept += 1;
                } else if !f.sites_pruned && !f.facts.call_sites.is_empty() {
                    off_path.push((*path).clone());
                }
            } else if f.sites_pruned {
                missing_sites.push((*path).clone());
            }
        }
        stats.missing_sites = missing_sites.len();

        // 2. Resolution of the candidate files' call sites. One entry per resolved site in
        // resolution order; sorted and reduced to one per (caller, callee) below.
        let mut pairs: Vec<(usize, usize, u32, EdgeConfidence, &'static str, u16)> = Vec::new();
        let mut budget = match self.graph.call_site_budget {
            0 => MAX_DERIVED_CALL_SITES,
            n => n,
        };
        for (i, (_, f)) in self.files.iter().enumerate() {
            if !candidate[i] {
                continue;
            }
            for site in &f.facts.call_sites {
                if budget == 0 {
                    stats.sites_skipped += 1;
                    continue;
                }
                budget -= 1;
                stats.sites_resolved += 1;
                let Some(caller_fact) = f.facts.callables.get(site.caller as usize) else {
                    continue;
                };
                let caller = self.offsets[i] + site.caller as usize;
                let (targets, via) = self.resolve_site(
                    i,
                    caller_fact.owner.as_deref(),
                    site.callee.as_str(),
                    &site.receiver,
                );
                for (t, confidence) in targets {
                    pairs.push((caller, t, site.line, confidence, via, NO_RULE));
                }
            }
        }
        for e in &declared.edges {
            if candidate[self.callable(e.caller).0] {
                pairs.push((
                    e.caller,
                    e.target,
                    e.line,
                    e.confidence,
                    "declared",
                    e.rule as u16,
                ));
            }
        }
        // The best site per (caller, callee): strongest confidence, then lowest line; a
        // stable sort keeps the first resolved one on a full tie.
        pairs.sort_by_key(|p| (p.0, p.1, confidence_rank(p.3), p.2));
        pairs.dedup_by_key(|p| (p.0, p.1));
        pairs.shrink_to_fit();
        stats.resolved_pairs = pairs.len();

        // 3. Callable-level pruning: entry -> ... -> producer. `pairs` is sorted by caller:
        // the callees of a caller are a contiguous slice; the callers of a callee are found
        // in the same list sorted the other way.
        let out_edges: Vec<(usize, usize)> = pairs.iter().map(|p| (p.0, p.1)).collect();
        let mut in_edges: Vec<(usize, usize)> = out_edges.iter().map(|&(a, b)| (b, a)).collect();
        in_edges.sort_unstable();
        let mut entries = BTreeSet::new();
        let mut producers = BTreeSet::new();
        // `constructed_methods` per anchoring callable, not per line: several sites may
        // lie in one constructor.
        let mut constructed: FastMap<usize, Vec<usize>> = FastMap::default();
        // Sites anchored on methods other than their enclosing callable (a Go
        // constructor), for the chain engine: site node -> global callables.
        let mut site_methods: Vec<(NodeId, usize)> = Vec::new();
        // Entry sites anchored by an `EntryRef`, resolved or not.
        let mut ref_sites: HashMap<NodeId, EdgeConfidence> = HashMap::new();
        for i in (0..n).filter(|&i| candidate[i]) {
            let (_, file_facts) = self.files[i];
            let refs = &file_facts.facts.entry_refs;
            for (lines, set, is_entry) in [
                (&entry_lines[i], &mut entries, true),
                (&producer_lines[i], &mut producers, false),
            ] {
                for &(l, site) in lines {
                    // `signal.connect(handler)`: the entry is the function `handler` names, never
                    // the one that registers it (`ready()` would walk every handler connected
                    // there). A handler nothing resolves anchors nothing.
                    let name = self.graph.nodes.get(&site).map(|n| &n.name);
                    let mine = |r: &&EntryRef| r.line as usize == l && Some(&r.topic) == name;
                    if is_entry && refs.iter().any(|r| mine(&r)) {
                        // Two registrations of one signal on a line cannot be told apart: neither
                        // anchors the site.
                        let ambiguous = refs.iter().filter(|r| mine(r)).count() > 1;
                        let mut weakest = if ambiguous {
                            EdgeConfidence::Heuristic
                        } else {
                            EdgeConfidence::Exact
                        };
                        for r in refs.iter().filter(|r| mine(r)).filter(|_| !ambiguous) {
                            for (t, c) in
                                self.resolve_site(i, None, r.callee.as_str(), &r.receiver).0
                            {
                                if confidence_rank(c) > confidence_rank(weakest) {
                                    weakest = c;
                                }
                                set.insert(t);
                                site_methods.push((site, t));
                            }
                        }
                        ref_sites.insert(site, weakest);
                        continue;
                    }
                    if let Some(c) = self.enclosing(i, l) {
                        set.insert(c);
                        let methods = constructed
                            .entry(c)
                            .or_insert_with(|| self.constructed_methods(i, c));
                        set.extend(methods.iter().copied());
                        site_methods.extend(methods.iter().map(|&m| (site, m)));
                    } else if let Some(end) = self.graph.nodes.get(&site).map(|n| n.line_end) {
                        // A class-level handler (`@CommandHandler(X) class H { execute() {} }`).
                        let methods = self.handler_methods(i, l, end);
                        set.extend(methods.iter().copied());
                        site_methods.extend(methods.iter().map(|&m| (site, m)));
                    }
                }
            }
        }
        drop(constructed);
        let real_producers = producers.clone();
        // A marked callable counts only in a candidate file, like a site: a file off every
        // entry -> producer path holds no path.
        for (g, set) in [
            (&marked.entries, &mut entries),
            (&marked.sinks, &mut producers),
        ] {
            set.extend(g.keys().copied().filter(|&c| candidate[self.callable(c).0]));
        }
        // A declared dispatch target is kept as a path leaf, as if a `sink` mark selected it
        // (T97): the hop the project wrote must not vanish because the target publishes nothing.
        // Only a declared edge whose caller an entry reaches counts (an edge from an unreached
        // caller says nothing about this target); its rule, the first in configured order, labels it.
        let fwd = reach(entries, &out_edges);
        let mut declared_target: BTreeMap<usize, usize> = BTreeMap::new();
        for e in &declared.edges {
            if fwd.contains(&e.caller) && candidate[self.callable(e.target).0] {
                declared_target.entry(e.target).or_insert(e.rule);
            }
        }
        producers.extend(declared_target.keys().copied());
        let bwd = reach(producers, &in_edges);
        let kept: BTreeSet<usize> = fwd.intersection(&bwd).copied().collect();
        // Only a target with nothing kept past it is a leaf: one that goes on to a publish is
        // an ordinary step, and "publishes nothing" would be false of it.
        declared_target.retain(|&t, _| {
            kept.contains(&t)
                && !real_producers.contains(&t)
                && !marked.entries.contains_key(&t)
                && !marked.sinks.contains_key(&t)
                && !out_edges[out_edges.partition_point(|e| e.0 < t)..]
                    .iter()
                    .take_while(|e| e.0 == t)
                    .any(|e| e.1 != t && kept.contains(&e.1))
        });

        // Materialize, ids in (path, line, name) order.
        let mut order: Vec<(usize, &'g CallableFact, usize)> = kept
            .iter()
            .map(|&g| {
                let (file, c) = self.callable(g);
                (file, c, g)
            })
            .collect();
        order.sort_by(|a, b| {
            (a.0, a.1.line_start, &a.1.owner, &a.1.name, a.2).cmp(&(
                b.0,
                b.1.line_start,
                &b.1.owner,
                &b.1.name,
                b.2,
            ))
        });
        let mut id_of: HashMap<usize, NodeId> = HashMap::new();
        let mut callables = Vec::with_capacity(order.len());
        let mut by_file: HashMap<FilePath, Vec<u32>> = HashMap::new();
        let mut call_marks: HashMap<NodeId, super::marks::CallMark> = HashMap::new();
        for (k, (file, c, g)) in order.into_iter().enumerate() {
            let (path, f) = self.files[file];
            let id = CALLABLE_ID_BASE + k as NodeId;
            id_of.insert(g, id);
            by_file.entry(path.clone()).or_default().push(k as u32);
            let mut name = match &c.owner {
                Some(o) => CompactStr::new(format!("{o}.{}", c.name)),
                None => c.name.clone(),
            };
            // A callable that is both shows its entry mark; the display name is the rule's.
            if let Some((role, rule)) = marked
                .entries
                .get(&g)
                .map(|&r| (crate::config::MarkRole::Entry, r))
                .or_else(|| {
                    marked
                        .sinks
                        .get(&g)
                        .map(|&r| (crate::config::MarkRole::Sink, r))
                })
            {
                if let Some(shown) = self.display_name(rule, c) {
                    name = shown;
                }
                if let Some(m) = self.graph.marks.get(rule) {
                    call_marks.insert(
                        id,
                        super::marks::CallMark {
                            role,
                            label: m.label.clone(),
                        },
                    );
                }
            }
            if let Some(r) = declared_target
                .get(&g)
                .and_then(|&r| self.graph.dispatch.get(r))
            {
                call_marks.insert(
                    id,
                    super::marks::CallMark {
                        role: crate::config::MarkRole::Sink,
                        label: compact_str::format_compact!(
                            "{}, publishes nothing statically resolved",
                            r.reason
                        ),
                    },
                );
            }
            callables.push(ContractNode {
                id,
                name,
                kind: NodeKind::Callable,
                file_path: path.clone(),
                line_start: c.line_start as usize,
                line_end: c.line_end as usize,
                package: f.package.clone(),
                repo_id: f.repo_id,
                signature: None,
                docstring: None,
            });
        }
        let mut edges = Vec::new();
        for &(a, b, line, confidence, via, rule) in &pairs {
            if let (Some(&from), Some(&to)) = (id_of.get(&a), id_of.get(&b)) {
                // A declared edge names its rule's reason where a resolved one names its rule.
                let metadata = match self.graph.dispatch.get(usize::from(rule)) {
                    Some(r) if rule != NO_RULE => {
                        compact_str::format_compact!("declared: {} L{line}", r.reason)
                    }
                    _ => compact_str::format_compact!("{via} L{line}"),
                };
                edges.push(ContractEdge {
                    from,
                    to,
                    kind: EdgeKind::Calls,
                    metadata: Some(metadata),
                    confidence,
                });
            }
        }
        edges.sort_by_key(|e| (e.from, e.to));
        let mut site_anchors: HashMap<NodeId, Vec<NodeId>> = HashMap::new();
        for (site, m) in site_methods {
            if let Some(&id) = id_of.get(&m) {
                site_anchors.entry(site).or_default().push(id);
            }
        }
        for v in site_anchors.values_mut() {
            v.sort_unstable();
            v.dedup();
        }
        stats.callables = callables.len();
        stats.calls = edges.len();
        stats.dispatch_overflow = self.dispatch_overflow;
        stats.pairs_capped = self.pairs_capped;
        stats.hops_capped = self.hops_capped.get();
        stats.dispatch_capped = declared.capped;
        stats.dispatch_arg_unresolved = declared.arg_unresolved;
        stats.mark_capped = marked.capped;
        (
            DerivedCalls {
                callables,
                edges,
                by_file,
                site_anchors,
                ref_sites,
                stats,
                missing_sites,
                dispatch_hits: declared.hits,
                marks: call_marks,
                mark_hits: marked.hits,
            },
            off_path,
        )
    }
}

/// Files reachable from `starts` over `adj` (iterative).
fn bfs(starts: impl Iterator<Item = usize>, adj: &[Vec<usize>], n: usize) -> Vec<bool> {
    let mut seen = vec![false; n];
    let mut queue: VecDeque<usize> = VecDeque::new();
    for s in starts {
        if !seen[s] {
            seen[s] = true;
            queue.push_back(s);
        }
    }
    while let Some(i) = queue.pop_front() {
        for &j in &adj[i] {
            if !seen[j] {
                seen[j] = true;
                queue.push_back(j);
            }
        }
    }
    seen
}

/// Callables reachable from `starts` over `edges` (sorted `(from, to)` pairs), the
/// starts included (iterative).
fn reach(starts: BTreeSet<usize>, edges: &[(usize, usize)]) -> BTreeSet<usize> {
    let mut seen = starts.clone();
    let mut stack: Vec<usize> = starts.into_iter().collect();
    while let Some(i) = stack.pop() {
        let lo = edges.partition_point(|e| e.0 < i);
        let hi = edges.partition_point(|e| e.0 <= i);
        for &(_, j) in &edges[lo..hi] {
            if seen.insert(j) {
                stack.push(j);
            }
        }
    }
    seen
}
