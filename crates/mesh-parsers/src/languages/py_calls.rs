//! Python call facts for the 9.0 calls layer: module functions and class methods,
//! the dependencies a class receives through annotated `__init__` parameters
//! (`def __init__(self, dep: Dep): self._dep = dep`), annotated class attributes
//! (dataclass style) and `self.x: T = ...`, imports and class heritage, and the
//! calls the resolver can follow. Resolution happens in
//! `mesh_core::contracts::calls`.
//!
//! A parameter without an annotation gives no type, hence no edge: no name-based
//! guess. Recorded on purpose, and nothing else: `self.m()`, `self.dep.m()` on an
//! annotated dependency, `mod.f()` on an imported module, `f()` of an imported
//! function and `f()` of a module-level function of the file. Calls on locals and
//! parameters are dropped, except `name.m()` where `name` is the receiver of an
//! `[[engines.calls.dispatch]]` rule (`CallReceiver::Local`, resolved only through the rules; with
//! no rule nothing changes): a parameter, assignment, loop, `with` / `except` alias or
//! walrus target that carries the name of an imported module or function keeps its
//! call out of the facts (limit: a name bound after the call in document order, or in
//! a nested function, is judged by the enclosing callable as a whole, see `Shadows`).
//!
//! Every walk is iterative, every list is capped per file and a hit cap sets
//! `CallFacts::capped` (counted in `IndexHealth`).

use super::call_support::{
    collect_sites, collect_sites_with_args, is_ident, prune_unused, read_call_args, Shadows,
};
use super::py_signals;
use super::ts_calls::{text, walk, Builder, MAX_DECLS_PER_FILE};
use mesh_core::{ArgGate, CallFacts, CallReceiver, CompactStr, EntryRef, TypeFact, TypeFactKind};
use std::collections::{HashMap, HashSet};
use tree_sitter::{Node, Tree};

/// Bindings of one name in one callable: how many, and the class and end byte of the assignment
/// when the only one is `name = Cls(..)`.
type Binds = (u32, Option<(CompactStr, usize)>);

/// Annotations that name no workspace class.
const BUILTIN_TYPES: &[&str] = &[
    "Any", "bool", "bytes", "Callable", "dict", "Dict", "float", "int", "List", "list", "None",
    "object", "Set", "set", "str", "Tuple", "tuple",
];

/// Standard-library modules a workspace rarely shadows: their calls (`os.path.join`,
/// `json.dumps`, ...) are the bulk of all module-qualified calls and are not recorded.
const STDLIB_MODULES: &[&str] = &[
    "abc",
    "argparse",
    "asyncio",
    "base64",
    "collections",
    "contextlib",
    "copy",
    "csv",
    "dataclasses",
    "datetime",
    "decimal",
    "enum",
    "functools",
    "hashlib",
    "heapq",
    "http",
    "inspect",
    "io",
    "itertools",
    "json",
    "logging",
    "math",
    "operator",
    "os",
    "pathlib",
    "pickle",
    "random",
    "re",
    "shutil",
    "signal",
    "socket",
    "sqlite3",
    "string",
    "struct",
    "subprocess",
    "sys",
    "tempfile",
    "textwrap",
    "threading",
    "time",
    "traceback",
    "typing",
    "unittest",
    "urllib",
    "uuid",
    "warnings",
    "weakref",
    "zlib",
];

/// `Dep`, `"Dep"`, `Optional[Dep]`, `Dep | None`, `mod.Dep`, `Dep[T]` -> `Dep` / `mod.Dep`;
/// containers, builtins and anything not a plain name -> `None`.
fn annotation_type(raw: &str) -> Option<String> {
    let mut t = raw.trim().trim_matches(|c| c == '"' || c == '\'').trim();
    if let Some(inner) = t
        .strip_prefix("Optional[")
        .and_then(|r| r.strip_suffix(']'))
    {
        t = inner.trim();
    }
    if t.contains('|') {
        t = t.split('|').map(str::trim).find(|p| *p != "None")?;
    }
    let t = t.split('[').next()?.trim();
    let plain = !t.is_empty()
        && t.split('.').all(is_ident)
        && !BUILTIN_TYPES.contains(&t.rsplit('.').next().unwrap_or(t));
    plain.then(|| t.to_string())
}

/// The class whose body directly holds `def_node` (a function or its decorated wrapper).
fn enclosing_class<'s>(def_node: Node, source: &'s [u8]) -> Option<&'s str> {
    let block = def_node.parent()?;
    if block.kind() != "block" {
        return None;
    }
    let class = block.parent()?;
    if class.kind() != "class_definition" {
        return None;
    }
    text(class.child_by_field_name("name")?, source)
}

/// `__init__(self, dep: Dep)` followed by `self._dep = dep` (or `self._dep: Dep = ...`).
fn init_injections(b: &mut Builder, func: Node, class: &str, source: &[u8]) {
    let mut typed: HashMap<&str, String> = HashMap::new();
    if let Some(params) = func.child_by_field_name("parameters") {
        let mut cursor = params.walk();
        for p in params.named_children(&mut cursor) {
            let (name, ty) = match p.kind() {
                "typed_parameter" => {
                    let mut c2 = p.walk();
                    let name = p
                        .named_children(&mut c2)
                        .find(|c| c.kind() == "identifier")
                        .and_then(|n| text(n, source));
                    (name, p.child_by_field_name("type"))
                }
                "typed_default_parameter" => (
                    p.child_by_field_name("name").and_then(|n| text(n, source)),
                    p.child_by_field_name("type"),
                ),
                _ => continue,
            };
            if let (Some(name), Some(ty)) = (name, ty.and_then(|t| text(t, source))) {
                if let Some(ty) = annotation_type(ty) {
                    typed.insert(name, ty);
                }
            }
        }
    }
    let Some(body) = func.child_by_field_name("body") else {
        return;
    };
    walk(body, &mut |node| {
        if node.kind() != "assignment" {
            return;
        }
        let Some(left) = node.child_by_field_name("left") else {
            return;
        };
        if left.kind() != "attribute" {
            return;
        }
        let is_self = left
            .child_by_field_name("object")
            .and_then(|o| text(o, source))
            == Some("self");
        let Some(field) = left
            .child_by_field_name("attribute")
            .and_then(|a| text(a, source))
        else {
            return;
        };
        if !is_self {
            return;
        }
        let annotated = node
            .child_by_field_name("type")
            .and_then(|t| text(t, source))
            .and_then(annotation_type);
        let from_param = node
            .child_by_field_name("right")
            .and_then(|r| text(r, source))
            .and_then(|r| typed.get(r).cloned());
        if let Some(ty) = annotated.or(from_param) {
            b.injection(class, field, &ty);
        }
    });
}

/// The call facts of one parsed Python file.
pub fn extract(tree: &Tree, source: &[u8], receivers: &[String], gate: &ArgGate) -> CallFacts {
    let root = tree.root_node();
    let mut b = Builder::new();

    walk(root, &mut |node| match node.kind() {
        "import_statement" => {
            let mut cursor = node.walk();
            for n in node.children_by_field_name("name", &mut cursor) {
                match n.kind() {
                    "aliased_import" => {
                        if let (Some(module), Some(alias)) = (
                            n.child_by_field_name("name").and_then(|m| text(m, source)),
                            n.child_by_field_name("alias").and_then(|a| text(a, source)),
                        ) {
                            b.import(alias, "*", module);
                        }
                    }
                    // `import a.b` binds `a`, whose attributes are not followed.
                    "dotted_name" => {
                        if let Some(m) = text(n, source).filter(|m| !m.contains('.')) {
                            b.import(m, "*", m);
                        }
                    }
                    _ => {}
                }
            }
        }
        "import_from_statement" => {
            let Some(module) = node
                .child_by_field_name("module_name")
                .and_then(|m| text(m, source))
            else {
                return;
            };
            let mut cursor = node.walk();
            for n in node.children_by_field_name("name", &mut cursor) {
                match n.kind() {
                    "dotted_name" => {
                        if let Some(name) = text(n, source) {
                            b.import(name, name, module);
                        }
                    }
                    "aliased_import" => {
                        if let (Some(name), Some(alias)) = (
                            n.child_by_field_name("name").and_then(|m| text(m, source)),
                            n.child_by_field_name("alias").and_then(|a| text(a, source)),
                        ) {
                            b.import(alias, name, module);
                        }
                    }
                    _ => {}
                }
            }
            let mut c2 = node.walk();
            if node
                .children(&mut c2)
                .any(|c| c.kind() == "wildcard_import")
            {
                b.import("*", "*", module);
            }
        }
        "class_definition" => {
            let Some(name) = node
                .child_by_field_name("name")
                .and_then(|n| text(n, source))
            else {
                return;
            };
            let mut extends = Vec::new();
            let mut abstract_base = false;
            if let Some(args) = node.child_by_field_name("superclasses") {
                let mut cursor = args.walk();
                for a in args.named_children(&mut cursor) {
                    let Some(t) = text(a, source) else { continue };
                    match a.kind() {
                        "identifier" | "attribute" => {
                            let base = t.rsplit('.').next().unwrap_or(t);
                            abstract_base |= matches!(base, "ABC" | "Protocol");
                            extends.push(CompactStr::new(t));
                        }
                        "keyword_argument" => abstract_base |= t.contains("ABCMeta"),
                        _ => {}
                    }
                }
            }
            let fact = TypeFact {
                name: CompactStr::new(name),
                kind: if abstract_base {
                    TypeFactKind::Abstract
                } else {
                    TypeFactKind::Class
                },
                extends,
                implements: Vec::new(),
                methods: Vec::new(),
            };
            Builder::push_capped(
                &mut b.facts.types,
                fact,
                MAX_DECLS_PER_FILE,
                &mut b.facts.capped,
            );
            // Dataclass-style annotated attributes: `repo: Repo`.
            if let Some(body) = node.child_by_field_name("body") {
                let mut cursor = body.walk();
                for st in body.named_children(&mut cursor) {
                    if st.kind() != "expression_statement" {
                        continue;
                    }
                    let Some(assign) = st.named_child(0).filter(|a| a.kind() == "assignment")
                    else {
                        continue;
                    };
                    let field = assign
                        .child_by_field_name("left")
                        .filter(|l| l.kind() == "identifier")
                        .and_then(|l| text(l, source));
                    let ty = assign
                        .child_by_field_name("type")
                        .and_then(|t| text(t, source))
                        .and_then(annotation_type);
                    if let (Some(field), Some(ty)) = (field, ty) {
                        b.injection(name, field, &ty);
                    }
                }
            }
        }
        "function_definition" => {
            let Some(name) = node
                .child_by_field_name("name")
                .and_then(|n| text(n, source))
            else {
                return;
            };
            // The decorators belong to the callable's lines (a route or a task is
            // registered on the decorator line).
            let outer = node
                .parent()
                .filter(|p| p.kind() == "decorated_definition")
                .unwrap_or(node);
            let in_module = outer.parent().is_some_and(|p| p.kind() == "module");
            let owner = enclosing_class(outer, source);
            if owner.is_none() && !in_module {
                return;
            }
            b.callable(outer, name, owner);
            if let (Some(owner), "__init__") = (owner, name) {
                init_injections(&mut b, node, owner, source);
            }
        }
        _ => {}
    });

    let fields: HashSet<(CompactStr, CompactStr)> = b
        .facts
        .injections
        .iter()
        .map(|i| (i.class.clone(), i.field.clone()))
        .collect();
    let derived: HashSet<CompactStr> = b
        .facts
        .types
        .iter()
        .filter(|t| !t.extends.is_empty())
        .map(|t| t.name.clone())
        .collect();
    let stdlib = |i: &mesh_core::ImportFact| {
        STDLIB_MODULES.contains(&i.module.split('.').next().unwrap_or_default())
    };
    let modules: HashSet<CompactStr> = b
        .facts
        .imports
        .iter()
        .filter(|i| i.local != "*" && !i.local.starts_with(char::is_uppercase) && !stdlib(i))
        .map(|i| i.local.clone())
        .collect();
    let functions: HashSet<CompactStr> = b
        .facts
        .imports
        .iter()
        .filter(|i| i.exported != "*" && !i.local.starts_with(char::is_uppercase) && !stdlib(i))
        .map(|i| i.local.clone())
        .collect();
    let free: HashSet<CompactStr> = b
        .facts
        .callables
        .iter()
        .filter(|c| c.owner.is_none())
        .map(|c| c.name.clone())
        .collect();

    // Classes a call `Cls(..)` may construct: a from-imported name (not stdlib) or a class of the
    // file, capitalised. `mod.Cls()` is not read.
    let ctor_types: HashSet<CompactStr> = b
        .facts
        .imports
        .iter()
        .filter(|i| i.exported != "*" && !stdlib(i))
        .map(|i| i.local.clone())
        .chain(b.facts.types.iter().map(|t| t.name.clone()))
        .filter(|n| n.starts_with(char::is_uppercase))
        .collect();
    // Per (caller, name): every binding of the name in the callable and, when the only one is
    // `name = Cls(..)`, the class and the end byte of that assignment. A first walk counts them all
    // so that a binding after the call, a comprehension target or a nested import cancels the local
    // for every use (the second walk reads the final counts).
    let mut ctor_binds: HashMap<(u32, CompactStr), Binds> = HashMap::new();
    {
        let mut seen = Shadows::default();
        collect_sites(&mut b, root, &mut |node, caller, fact| {
            let built = (node.kind() == "assignment")
                .then(|| constructed_by(node, source, &ctor_types, &|c| seen.has(caller, c)))
                .flatten();
            bind_locals(node, source, &mut |name| {
                seen.bind(caller, name);
                let e = ctor_binds
                    .entry((caller, CompactStr::new(name)))
                    .or_default();
                e.0 += 1;
                e.1 = built
                    .as_ref()
                    .filter(|(n, _)| e.0 == 1 && *n == name)
                    .map(|(_, t)| (t.clone(), node.end_byte()));
            });
            // Bindings `bind_locals` does not report still cancel a constructed local.
            other_bindings(node, source, &fact.name, &mut |name| {
                let e = ctor_binds
                    .entry((caller, CompactStr::new(name)))
                    .or_default();
                e.0 += 1;
                e.1 = None;
            });
            None
        });
    }
    let mut shadows = Shadows::default();
    collect_sites_with_args(
        &mut b,
        root,
        &mut |node, caller, fact| {
            if node.kind() != "call" {
                bind_locals(node, source, &mut |name| shadows.bind(caller, name));
                return None;
            }
            let function = node.child_by_field_name("function")?;
            let owner = fact.owner.as_deref();
            let site = (|| match function.kind() {
                "identifier" => {
                    let name = text(function, source)?;
                    if shadows.has(caller, name) {
                        None
                    } else if functions.contains(name) {
                        Some((CompactStr::new(name), CallReceiver::ImportedSymbol))
                    } else if free.contains(name) {
                        Some((CompactStr::new(name), CallReceiver::SameModule))
                    } else {
                        None
                    }
                }
                "attribute" => {
                    let callee =
                        CompactStr::new(text(function.child_by_field_name("attribute")?, source)?);
                    let object = function.child_by_field_name("object")?;
                    match object.kind() {
                        "identifier" => {
                            let name = text(object, source)?;
                            if owner.is_some() && matches!(name, "self" | "cls") {
                                Some((callee, CallReceiver::This))
                            } else if modules.contains(name)
                            && !shadows.has(caller, name)
                            // A from-imported object a rule names is a receiver, not a module.
                            && !(functions.contains(name) && receivers.iter().any(|r| r == name))
                            {
                                Some((callee, CallReceiver::Namespace(CompactStr::new(name))))
                            } else if receivers.iter().any(|r| r == name) {
                                // A local, parameter or from-imported object a dispatch rule names.
                                Some((callee, CallReceiver::Local(CompactStr::new(name))))
                            } else {
                                // `x = Cls(..)` bound once in this callable.
                                match ctor_binds.get(&(caller, CompactStr::new(name))) {
                                    Some((_, Some((t, built_at))))
                                        if node.start_byte() >= *built_at =>
                                    {
                                        Some((callee, CallReceiver::ConstructedLocal(t.clone())))
                                    }
                                    _ => None,
                                }
                            }
                        }
                        // `Cls(..).m()`.
                        "call" => {
                            let ctor = object.child_by_field_name("function")?;
                            let t = text(ctor, source).filter(|t| {
                                ctor.kind() == "identifier"
                                    && ctor_types.contains(*t)
                                    && !shadows.has(caller, t)
                            })?;
                            Some((callee, CallReceiver::Constructed(CompactStr::new(t))))
                        }
                        "attribute" => {
                            let base = object.child_by_field_name("object")?;
                            let field = text(object.child_by_field_name("attribute")?, source)?;
                            let owner = owner?;
                            if base.kind() == "identifier"
                                && text(base, source) == Some("self")
                                && (derived.contains(owner)
                                    || fields.contains(&(
                                        CompactStr::new(owner),
                                        CompactStr::new(field),
                                    )))
                            {
                                Some((callee, CallReceiver::InjectedField(CompactStr::new(field))))
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                }
                _ => None,
            })();
            // A callee an argument rule names is kept for its argument even when nothing resolves it.
            site.or_else(|| {
                let name = match function.kind() {
                    "identifier" => text(function, source)?,
                    "attribute" => text(function.child_by_field_name("attribute")?, source)?,
                    _ => return None,
                };
                gate.matches(name)
                    .then(|| (CompactStr::new(name), CallReceiver::ArgOnly))
            })
        },
        &mut |node, callee| {
            if gate.is_empty() || node.kind() != "call" {
                return Vec::new();
            }
            // A keyword or a spread at or before the position makes it unreliable.
            read_call_args(
                gate,
                node,
                source,
                callee,
                &["keyword_argument", "list_splat", "dictionary_splat"],
            )
        },
    );

    // `signal.connect(handler)` (Django): the entry site the registration makes is anchored on
    // `handler`, not on the function that registers it. Every such registration is recorded, one
    // that names nothing as `ArgOnly`: the site is then anchored on nothing, never on `ready()`.
    // shortcut: a handler name rebound locally, and `self.method` handlers, are not followed.
    let signals = py_signals::Signals::scan(tree, source);
    if signals.django() {
        let mut capped = false;
        let mut refs = Vec::new();
        walk(root, &mut |node| {
            if node.kind() != "call" {
                return;
            }
            let Some(c) = py_signals::connect_call(node, source, &signals) else {
                return;
            };
            let name = |n: Node| text(n, source).map(CompactStr::new);
            let (callee, receiver) = match c.handler.kind() {
                "identifier" => {
                    let n = text(c.handler, source).unwrap_or_default();
                    if functions.contains(n) {
                        (CompactStr::new(n), CallReceiver::ImportedSymbol)
                    } else if free.contains(n) {
                        (CompactStr::new(n), CallReceiver::SameModule)
                    } else {
                        (CompactStr::new(n), CallReceiver::ArgOnly)
                    }
                }
                "attribute" => {
                    let callee = c
                        .handler
                        .child_by_field_name("attribute")
                        .and_then(name)
                        .unwrap_or_default();
                    let module = c
                        .handler
                        .child_by_field_name("object")
                        .filter(|o| o.kind() == "identifier")
                        .and_then(|o| text(o, source))
                        .filter(|m| modules.contains(*m));
                    match module {
                        Some(m) => (callee, CallReceiver::Namespace(CompactStr::new(m))),
                        None => (callee, CallReceiver::ArgOnly),
                    }
                }
                _ => (CompactStr::default(), CallReceiver::ArgOnly),
            };
            Builder::push_capped(
                &mut refs,
                EntryRef {
                    line: c.line as u32,
                    topic: CompactStr::new(&c.topic),
                    callee,
                    receiver,
                },
                MAX_DECLS_PER_FILE,
                &mut capped,
            );
        });
        b.facts.entry_refs = refs;
        b.facts.capped |= capped;
    }

    prune_unused(&mut b);
    b.facts.shrink_to_fit();
    b.facts
}

/// Names bound by statements `bind_locals` does not report: an import, a nested `def` or `class`,
/// `global` / `nonlocal`, and every identifier of a `match` pattern (a capture; a class name in the
/// pattern is taken too, which only cancels more).
fn other_bindings(node: Node, source: &[u8], own: &str, bind: &mut dyn FnMut(&str)) {
    let mut cursor = node.walk();
    match node.kind() {
        "import_statement" | "import_from_statement" => {
            let from = node.kind() == "import_from_statement";
            for n in node.children_by_field_name("name", &mut cursor) {
                let bound = match n.kind() {
                    "aliased_import" => n.child_by_field_name("alias"),
                    _ => Some(n),
                };
                if let Some(t) = bound.and_then(|n| text(n, source)) {
                    bind(if from {
                        t
                    } else {
                        t.split('.').next().unwrap_or(t)
                    });
                }
            }
        }
        "function_definition" | "class_definition" => {
            // The callable's own `def` binds its name outside its body.
            if let Some(t) = node
                .child_by_field_name("name")
                .and_then(|n| text(n, source))
                .filter(|t| *t != own)
            {
                bind(t);
            }
        }
        "global_statement" | "nonlocal_statement" => {
            for n in node.named_children(&mut cursor) {
                if let Some(t) = text(n, source) {
                    bind(t);
                }
            }
        }
        "case_pattern" => walk(node, &mut |n| {
            if n.kind() == "identifier" {
                if let Some(t) = text(n, source) {
                    bind(t);
                }
            }
        }),
        _ => {}
    }
}

/// `name = Cls(..)` (also `name: T = Cls(..)`): the bound name and the constructed class, when `Cls`
/// is one of `ctor_types`.
fn constructed_by(
    assign: Node,
    source: &[u8],
    ctor_types: &HashSet<CompactStr>,
    shadowed: &dyn Fn(&str) -> bool,
) -> Option<(String, CompactStr)> {
    let left = assign
        .child_by_field_name("left")
        .filter(|l| l.kind() == "identifier")?;
    let call = assign
        .child_by_field_name("right")
        .filter(|r| r.kind() == "call")?;
    let ctor = call
        .child_by_field_name("function")
        .filter(|f| f.kind() == "identifier")?;
    let ty = text(ctor, source).filter(|t| ctor_types.contains(*t) && !shadowed(t))?;
    Some((text(left, source)?.to_string(), CompactStr::new(ty)))
}

/// Calls `bind` with each name `node` binds locally: a parameter, an assignment or loop
/// target, a `with ... as` / `except ... as` alias, a walrus or a comprehension variable.
pub(super) fn bind_locals(node: Node, source: &[u8], bind: &mut dyn FnMut(&str)) {
    let mut targets: Vec<Node> = Vec::new();
    let mut cursor = node.walk();
    match node.kind() {
        "parameters" | "lambda_parameters" => {
            for p in node.named_children(&mut cursor) {
                match p.kind() {
                    "identifier" => targets.push(p),
                    "default_parameter" | "typed_default_parameter" => {
                        targets.extend(p.child_by_field_name("name"));
                    }
                    // `x: T`, `*args`, `**kwargs`: the name is the first named child.
                    _ => targets.extend(p.named_child(0)),
                }
            }
        }
        "assignment" | "augmented_assignment" => targets.extend(node.child_by_field_name("left")),
        "for_statement" | "for_in_clause" => targets.extend(node.child_by_field_name("left")),
        "named_expression" => targets.extend(node.child_by_field_name("name")),
        "as_pattern" => targets.extend(node.child_by_field_name("alias")),
        _ => {}
    }
    // Tuple and list targets (`a, (b, c) = ...`): only identifiers bind; `self.x = ...`
    // is an attribute and binds nothing.
    while let Some(t) = targets.pop() {
        match t.kind() {
            "identifier" => {
                if let Some(n) = text(t, source) {
                    bind(n);
                }
            }
            "pattern_list"
            | "tuple_pattern"
            | "list_pattern"
            | "list_splat_pattern"
            | "as_pattern_target"
            // `with g() as (a, b)`: the alias is an expression, not a pattern.
            | "tuple"
            | "list"
            | "parenthesized_expression" => {
                let mut c = t.walk();
                targets.extend(t.named_children(&mut c));
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decapitate::LanguageKind;
    use crate::guard::{AstGuard, ParseOutcome};

    fn facts(code: &str) -> CallFacts {
        match AstGuard::parse_with(
            LanguageKind::Python,
            code,
            AstGuard::INDEX_PARSE_TIMEOUT_MICROS,
            |tree| extract(tree, code.as_bytes(), &[], &ArgGate::default()),
        ) {
            ParseOutcome::Parsed(f) => f,
            _ => CallFacts::default(),
        }
    }

    fn facts_with(code: &str, receivers: &[&str]) -> CallFacts {
        let receivers: Vec<String> = receivers.iter().map(ToString::to_string).collect();
        match AstGuard::parse_with(
            LanguageKind::Python,
            code,
            AstGuard::INDEX_PARSE_TIMEOUT_MICROS,
            |tree| extract(tree, code.as_bytes(), &receivers, &ArgGate::default()),
        ) {
            ParseOutcome::Parsed(f) => f,
            _ => CallFacts::default(),
        }
    }

    fn sites(f: &CallFacts) -> Vec<(String, String, CallReceiver, u32)> {
        f.call_sites
            .iter()
            .map(|s| {
                let c = &f.callables[s.caller as usize];
                let caller = format!("{}.{}", c.owner.as_deref().unwrap_or(""), c.name);
                (caller, s.callee.to_string(), s.receiver.clone(), s.line)
            })
            .collect()
    }

    #[test]
    fn annotated_dependencies_and_receivers() {
        let f = facts(
            r#"from abc import ABC
from pkg.svc import Service, helper as util
from . import tasks
import json
import pkg.report as rep

class Handler(Base, ABC):
    repo: Repo
    def __init__(self, service: Service, plain, cache: "Optional[Cache]" = None):
        self._service = service
        self._plain = plain
        self._cache: Cache = cache or Cache()
        self.other = Other()

    @staticmethod
    def handle(self, msg):
        self._service.issue(msg)
        self._plain.go(msg)
        self.repo.save(msg)
        self.audit()
        util(msg)
        tasks.run(msg)
        rep.build(msg)
        json.dumps(msg)
        inherited = 1
        self.parent_dep.go()

    def audit(self):
        local()

def local():
    util(1)
"#,
        );
        let kinds: Vec<(&str, TypeFactKind)> =
            f.types.iter().map(|t| (t.name.as_str(), t.kind)).collect();
        assert_eq!(kinds, vec![("Handler", TypeFactKind::Abstract)]);
        assert_eq!(
            f.types[0].extends,
            vec![CompactStr::new("Base"), CompactStr::new("ABC")]
        );
        let inj: Vec<(&str, &str)> = f
            .injections
            .iter()
            .map(|i| (i.field.as_str(), i.declared_type.as_str()))
            .collect();
        // `_plain` has no annotation and `other` no declared type: no injection.
        assert_eq!(
            inj,
            vec![("repo", "Repo"), ("_service", "Service")],
            "{inj:?}"
        );
        let s = sites(&f);
        let h = "Handler.handle".to_string();
        let field = |n: &str| CallReceiver::InjectedField(n.into());
        assert!(s.contains(&(h.clone(), "issue".into(), field("_service"), 17)));
        assert!(s.contains(&(h.clone(), "save".into(), field("repo"), 19)));
        assert!(s.contains(&(h.clone(), "audit".into(), CallReceiver::This, 20)));
        assert!(s.contains(&(h.clone(), "util".into(), CallReceiver::ImportedSymbol, 21)));
        assert!(s.contains(&(
            h.clone(),
            "run".into(),
            CallReceiver::Namespace("tasks".into()),
            22
        )));
        assert!(s.contains(&(
            h.clone(),
            "build".into(),
            CallReceiver::Namespace("rep".into()),
            23
        )));
        // The class extends `Base`: a field the base may declare is kept for the resolver.
        assert!(s.contains(&(h.clone(), "go".into(), field("parent_dep"), 26)));
        assert!(s.contains(&(
            "Handler.audit".into(),
            "local".into(),
            CallReceiver::SameModule,
            29
        )));
        // The decorated method spans its decorator line.
        let handle = f
            .callables
            .iter()
            .find(|c| c.name == "handle")
            .map(|c| c.line_start);
        assert_eq!(handle, Some(15));
    }

    #[test]
    fn annotation_forms() {
        assert_eq!(annotation_type("Dep").as_deref(), Some("Dep"));
        assert_eq!(annotation_type("'Dep'").as_deref(), Some("Dep"));
        assert_eq!(
            annotation_type("Optional[mod.Dep]").as_deref(),
            Some("mod.Dep")
        );
        assert_eq!(annotation_type("None | Dep").as_deref(), Some("Dep"));
        assert_eq!(annotation_type("Repo[T]").as_deref(), Some("Repo"));
        assert_eq!(annotation_type("list[Dep]"), None);
        assert_eq!(annotation_type("str"), None);
        assert_eq!(annotation_type("Callable[[int], str]"), None);
    }

    #[test]
    fn locals_and_parameters_shadow_imported_names() {
        let f = facts(
            r#"import orders
from pkg import helper

def by_param(orders):
    orders.save()
    helper()

def by_local():
    orders = make()
    orders.save()

def by_loop(items):
    for helper in items:
        helper()

def by_with():
    with open_it() as orders:
        orders.save()

def not_shadowed():
    orders.save()
    helper()

def other_param(x):
    orders.save()
"#,
        );
        let s = sites(&f);
        let callers = |receiver: CallReceiver| -> Vec<&str> {
            s.iter()
                .filter(|c| c.2 == receiver)
                .map(|c| c.0.as_str())
                .collect()
        };
        // Only the functions that bind no such name keep their call.
        assert_eq!(
            callers(CallReceiver::Namespace("orders".into())),
            vec![".not_shadowed", ".other_param"],
            "{s:?}"
        );
        assert_eq!(
            callers(CallReceiver::ImportedSymbol),
            vec![".by_param", ".not_shadowed"],
            "{s:?}"
        );
    }

    #[test]
    fn nested_functions_are_not_callables() {
        let f = facts("def outer():\n    def inner():\n        pass\n    inner()\n");
        let names: Vec<&str> = f.callables.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["outer"]);
    }

    #[test]
    fn caps_are_flagged_not_silent() {
        let mut code =
            String::from("class Big:\n    def __init__(self, svc: Svc):\n        self.svc = svc\n");
        for k in 0..(super::super::ts_calls::MAX_CALLABLES_PER_FILE + 10) {
            code.push_str(&format!("    def m{k}(self):\n        self.svc.run()\n"));
        }
        let f = facts(&code);
        assert!(f.capped);
        assert_eq!(
            f.callables.len(),
            super::super::ts_calls::MAX_CALLABLES_PER_FILE
        );
    }
    #[test]
    fn a_call_on_a_local_is_recorded_only_for_a_receiver_a_dispatch_rule_names() {
        let code =
            "import json\n\ndef handle(event, registry):\n    registry.order_closed(event)\n    \
                    cache = make()\n    cache.order_closed(event)\n    json.dumps(event)\n    \
                    registry.other(event)\n";
        // No rule: the extraction is the one of before the rules existed.
        let none = facts_with(code, &[]);
        assert_eq!(none, facts(code));
        assert!(sites(&none).is_empty());
        // One receiver name: its calls only, the other local and the module are not.
        let named = facts_with(code, &["registry"]);
        let local = |n: &str| CallReceiver::Local(CompactStr::new(n));
        assert_eq!(
            sites(&named),
            vec![
                (
                    ".handle".to_string(),
                    "order_closed".to_string(),
                    local("registry"),
                    4
                ),
                (
                    ".handle".to_string(),
                    "other".to_string(),
                    local("registry"),
                    8
                ),
            ]
        );
        // `self` and an imported module keep their own receiver kinds.
        let code = "import pkg.tools as registry\n\nclass A:\n    def run(self):\n        \
                    self.go()\n        registry.go()\n";
        let kinds: Vec<CallReceiver> = sites(&facts_with(code, &["registry", "self"]))
            .into_iter()
            .map(|s| s.2)
            .collect();
        assert_eq!(
            kinds,
            vec![
                CallReceiver::This,
                CallReceiver::Namespace(CompactStr::new("registry"))
            ]
        );
    }
}
