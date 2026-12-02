//! Spring Cloud Stream in Java and Kotlin (9.0 ticket T28): the places that name a binding.
//! The binding -> destination join needs the module's configuration and happens at fold time
//! (`mesh_core::ScsTable`, [`super::FileIndex::link_scs`]).
//!
//! - functional beans: a `@Bean` method returning `java.util.function` `Consumer`, `Supplier`,
//!   `Function`, `BiConsumer` or `BiFunction` (imported or qualified: another `Consumer` is not
//!   one), or a Kotlin function type. Curried functions add inputs; a `Mono<Void>` output is
//!   none. A class that implements `Function` is not read.
//! - `StreamBridge.send(name, ..)` on a name every declaration of which is a `StreamBridge`.
//! - `@StreamListener(name)` (or its `@Input(name)` parameters) and its `@SendTo(name)`.
//!   `@Input` / `@Output` on a binding interface declare, they send nothing: not read.
//! - the legacy `@EnableBinding(Source::class)` producer: `source.output().send(..)` on a
//!   receiver declared as the framework `Source` or `Processor` (a binding interface of the
//!   application's own is not read).
//!
//! A name that is no literal, same-file constant or `Sink` / `Source` / `Processor` constant
//! is counted, never guessed: a `@Bean(name = X)` never falls back to the method name. So are
//! a function type curried past [`MAX_CURRY`] and the sites past the per-file cap. The walk
//! is iterative.

use mesh_core::scs::{identifier, ScsSite, ScsSiteKind, ScsSource};
use mesh_core::{member_consts::constant_is_a_name, CompactStr};
use std::collections::{HashMap, HashSet};
use tree_sitter::{Node, Tree};

/// Most binding sites kept per file.
pub const MAX_SCS_SITES_PER_FILE: usize = 256;
/// Curried function levels read.
const MAX_CURRY: usize = 8;
/// A receiver, name expression or constant declaration longer than this is none. It also keeps
/// a long call chain, whose every link holds the whole chain before it, from a quadratic read.
const MAX_NAME_BYTES: usize = 256;
const FUNCTIONS: [&str; 5] = [
    "Consumer",
    "BiConsumer",
    "Supplier",
    "Function",
    "BiFunction",
];

fn named<'t>(node: Node<'t>) -> Vec<Node<'t>> {
    node.named_children(&mut node.walk())
        .filter(|c| !c.is_extra())
        .collect()
}

fn child_of<'t>(node: Node<'t>, kind: &str) -> Option<Node<'t>> {
    named(node).into_iter().find(|c| c.kind() == kind)
}

fn last_segment(path: &str) -> &str {
    path.rsplit('.').next().unwrap_or(path)
}

/// `text` split at the commas outside `<>` and `()`.
fn split_top(text: &str) -> Vec<&str> {
    let (mut depth, mut start, mut previous) = (0i32, 0usize, ' ');
    let mut parts = Vec::new();
    for (i, c) in text.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            // The `>` of `->` closes nothing.
            '>' if previous == '-' => {}
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(text[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
        previous = c;
    }
    parts.push(text[start..].trim());
    parts.retain(|p| !p.is_empty());
    parts
}

/// What a file's imports say.
#[derive(Default)]
struct Imports {
    single: HashMap<String, String>,
    wildcard: Vec<String>,
}

impl Imports {
    fn add(&mut self, declaration: &str) {
        let mut words = declaration.trim_end_matches(';').split_whitespace().skip(1);
        let Some(mut path) = words.next() else {
            return;
        };
        if path == "static" {
            return;
        }
        path = path.trim_end_matches(';');
        if let Some(package) = path.strip_suffix(".*") {
            self.wildcard.push(package.to_string());
            return;
        }
        let local = match (words.next(), words.next()) {
            (Some("as"), Some(alias)) => alias,
            _ => last_segment(path),
        };
        self.single.insert(local.to_string(), path.to_string());
    }

    /// Whether the type written `name` is `package.simple`.
    fn is(&self, name: &str, package: &str, simple: &str) -> bool {
        let full = format!("{package}.{simple}");
        if name.contains('.') {
            return name == full;
        }
        match self.single.get(name) {
            Some(path) => *path == full,
            None => name == simple && self.wildcard.iter().any(|w| w == package),
        }
    }
}

struct Types<'a> {
    imports: &'a Imports,
    local: &'a HashSet<String>,
    kotlin: bool,
}

impl Types<'_> {
    fn function(&self, written: &str) -> Option<&'static str> {
        if self.local.contains(written) {
            return None;
        }
        let simple = match self.imports.single.get(written) {
            Some(path) => last_segment(path),
            None => last_segment(written),
        };
        FUNCTIONS
            .into_iter()
            .find(|f| *f == simple && self.imports.is(written, "java.util.function", f))
    }

    /// `(inputs, outputs)` of a function type as written. `None`: no function type;
    /// `Some(None)`: one curried past [`MAX_CURRY`].
    fn arity(&self, written: &str) -> Option<Option<(u8, u8)>> {
        let mut written = written.trim();
        let mut inputs = 0u8;
        for _ in 0..MAX_CURRY {
            written = written.trim_end_matches('?').trim();
            if self.kotlin && written.starts_with('(') {
                let mut depth = 0;
                let close = written.char_indices().find_map(|(i, c)| {
                    depth += i32::from(c == '(') - i32::from(c == ')');
                    (depth == 0).then_some(i)
                })?;
                let result = written[close + 1..].trim().strip_prefix("->")?.trim();
                let taken = split_top(&written[1..close]).len();
                inputs = inputs.saturating_add(u8::try_from(taken).ok()?);
                if result.starts_with('(') {
                    written = result;
                    continue;
                }
                let outputs = output_count(result);
                return (inputs > 0 || outputs > 0).then_some(Some((inputs, outputs)));
            }
            let (base, arguments) = match written.split_once('<') {
                Some((base, rest)) => (base.trim(), split_top(rest.strip_suffix('>')?)),
                None => (written, Vec::new()),
            };
            let (taken, result) = match self.function(base)? {
                "Consumer" => return Some(Some((inputs.saturating_add(1), 0))),
                "BiConsumer" => return Some(Some((inputs.saturating_add(2), 0))),
                "Supplier" => return Some(Some((inputs, 1))),
                "Function" => (1, arguments.get(1)),
                _ => (2, arguments.get(2)),
            };
            inputs = inputs.saturating_add(taken);
            let Some(result) = result else {
                return Some(Some((inputs, 1)));
            };
            let head = result.split('<').next().unwrap_or("").trim();
            if self.function(head).is_some() || (self.kotlin && result.starts_with('(')) {
                written = result;
                continue;
            }
            return Some(Some((inputs, output_count(result))));
        }
        Some(None)
    }
}

fn output_count(result: &str) -> u8 {
    let plain: String = result.chars().filter(|c| !c.is_whitespace()).collect();
    u8::from(!matches!(
        plain.as_str(),
        "Void" | "void" | "Unit" | "Mono<Void>" | "Mono<Unit>"
    ))
}

/// A binding name still to resolve against the whole file.
enum Name {
    Literal(String),
    Reference(String),
    Unreadable,
}

enum Pending {
    Listener,
    SendTo,
    /// `send` on this receiver, which must be a `StreamBridge`.
    Bridge(String),
    /// `output().send` on this receiver, which must be a framework `Source` or `Processor`.
    Output(String),
}

/// A `@Bean` method, kept until the whole file's constants are known.
struct BeanMethod {
    at: (u32, u32),
    /// The annotation's `name` / `value`, when it gives one.
    explicit: Option<Name>,
    method: String,
    returned: String,
}

struct Reader<'s> {
    source: &'s [u8],
    java: bool,
    imports: Imports,
    local_types: HashSet<String>,
    /// Declared name -> whether every declaration of it is a `StreamBridge`.
    bridges: HashMap<String, bool>,
    /// Declared name -> the one type it is declared with, `None` when two differ.
    declared: HashMap<String, Option<String>>,
    /// String constant -> its value, `None` when two differ.
    constants: HashMap<String, Option<String>>,
    beans: Vec<BeanMethod>,
    named: Vec<((u32, u32), Pending, Name)>,
}

impl<'s> Reader<'s> {
    fn text(&self, node: Node) -> &'s str {
        node.utf8_text(self.source).unwrap_or("")
    }

    /// The text of `node` when it is short enough to be a name, else nothing.
    fn short(&self, node: Node) -> &'s str {
        if node.end_byte() - node.start_byte() > MAX_NAME_BYTES {
            ""
        } else {
            self.text(node)
        }
    }

    /// `(simple name as written, arguments)` of every annotation of a declaration.
    fn annotations<'t>(&self, declaration: Node<'t>) -> Vec<(String, Vec<Node<'t>>)> {
        let mut out = Vec::new();
        for annotation in named(declaration) {
            if !matches!(annotation.kind(), "annotation" | "marker_annotation") {
                continue;
            }
            let (name, arguments) = if self.java {
                (
                    annotation.child_by_field_name("name"),
                    annotation.child_by_field_name("arguments"),
                )
            } else {
                match child_of(annotation, "constructor_invocation") {
                    Some(call) => (
                        child_of(call, "user_type"),
                        child_of(call, "value_arguments"),
                    ),
                    None => (child_of(annotation, "user_type"), None),
                }
            };
            if let Some(name) = name {
                out.push((
                    last_segment(self.text(name)).to_string(),
                    arguments.map(named).unwrap_or_default(),
                ));
            }
        }
        out
    }

    /// The name an annotation's arguments give under one of `keys` (or positionally).
    fn annotation_name(&self, arguments: &[Node], keys: &[&str]) -> Option<Name> {
        arguments.iter().find_map(|argument| {
            let written = self.text(*argument).trim();
            let value = match written.split_once('=') {
                Some((key, value)) if !key.contains('"') => {
                    if !keys.contains(&key.trim()) {
                        return None;
                    }
                    value.trim()
                }
                _ => written,
            };
            // `{"a"}` / `["a"]`: the first element.
            let value = value
                .trim_start_matches(['{', '['])
                .trim_end_matches(['}', ']']);
            Some(name_of(split_top(value).first().copied().unwrap_or("")))
        })
    }

    fn method(&mut self, method: Node) {
        let Some(modifiers) = child_of(method, "modifiers") else {
            return;
        };
        let annotations = self.annotations(modifiers);
        let Some(name) = method.child_by_field_name("name") else {
            return;
        };
        let at = (
            name.start_position().row as u32 + 1,
            method.end_position().row as u32 + 1,
        );
        if let Some((_, arguments)) = annotations.iter().find(|(n, _)| n == "Bean") {
            let spring = self
                .imports
                .single
                .get("Bean")
                .is_none_or(|p| p == "org.springframework.context.annotation.Bean");
            let returned = if self.java {
                method.child_by_field_name("type")
            } else {
                named(method)
                    .into_iter()
                    .skip_while(|c| c.kind() != "function_value_parameters")
                    .skip(1)
                    .find(|c| c.kind().ends_with("_type"))
            };
            if let (true, Some(returned)) = (spring, returned) {
                let bean = BeanMethod {
                    at,
                    explicit: self.annotation_name(arguments, &["name", "value"]),
                    method: self.text(name).to_string(),
                    returned: self.text(returned).to_string(),
                };
                self.beans.push(bean);
            }
        }
        let streams = "org.springframework.cloud.stream.annotation";
        let listener = annotations
            .iter()
            .find(|(n, _)| n == "StreamListener" && self.imports.is(n, streams, "StreamListener"));
        let Some((_, arguments)) = listener else {
            return;
        };
        match self.annotation_name(arguments, &["target", "value"]) {
            Some(binding) => self.named.push((at, Pending::Listener, binding)),
            None => self.input_parameters(method, at),
        }
        for (annotation, arguments) in &annotations {
            if annotation == "SendTo" {
                if let Some(binding) = self.annotation_name(arguments, &["value"]) {
                    self.named.push((at, Pending::SendTo, binding));
                }
            }
        }
    }

    /// The `@Input("x")` parameters of an argument-less `@StreamListener`.
    fn input_parameters(&mut self, method: Node, at: (u32, u32)) {
        let parameters = if self.java {
            method.child_by_field_name("parameters")
        } else {
            child_of(method, "function_value_parameters")
        };
        let Some(parameters) = parameters else {
            return;
        };
        let mut holders = named(parameters);
        let nested: Vec<Node> = holders.iter().flat_map(|h| named(*h)).collect();
        holders.extend(nested);
        let mut found = Vec::new();
        for holder in holders {
            for (annotation, arguments) in self.annotations(holder) {
                if annotation == "Input" {
                    if let Some(binding) = self.annotation_name(&arguments, &["value"]) {
                        found.push(binding);
                    }
                }
            }
        }
        for binding in found {
            self.named.push((at, Pending::Listener, binding));
        }
    }

    fn declare(&mut self, name: &str, ty: &str) {
        let bridge = last_segment(ty.trim_end_matches('?')) == "StreamBridge";
        *self.bridges.entry(name.to_string()).or_insert(bridge) &= bridge;
        let ty = ty.trim_end_matches('?').trim().to_string();
        let known = self
            .declared
            .entry(name.to_string())
            .or_insert(Some(ty.clone()));
        if known.as_ref() != Some(&ty) {
            *known = None;
        }
    }

    fn constant(&mut self, name: &str, value: &str) {
        let Name::Literal(value) = name_of(value) else {
            return;
        };
        match self.constants.get(name) {
            Some(Some(known)) if *known != value => {
                self.constants.insert(name.to_string(), None);
            }
            Some(_) => {}
            None => {
                self.constants.insert(name.to_string(), Some(value));
            }
        }
    }

    fn send(&mut self, call: Node, receiver: &str, argument: Option<Node>) {
        let receiver = receiver.trim_start_matches("this.");
        let Some(argument) = argument else {
            return;
        };
        let at = (
            call.start_position().row as u32 + 1,
            call.end_position().row as u32 + 1,
        );
        let compact: String = receiver.chars().filter(|c| !c.is_whitespace()).collect();
        if let Some(owner) = compact.strip_suffix(".output()") {
            let owner = owner.trim_start_matches("this.").to_string();
            self.named
                .push((at, Pending::Output(owner), Name::Literal("output".into())));
            return;
        }
        let target = name_of(self.short(argument).trim());
        self.named
            .push((at, Pending::Bridge(receiver.to_string()), target));
    }

    fn visit(&mut self, node: Node) {
        match node.kind() {
            "import_declaration" | "import" if node.is_named() => {
                let declaration = self.text(node);
                self.imports.add(declaration);
            }
            "class_declaration"
            | "interface_declaration"
            | "record_declaration"
            | "object_declaration" => {
                if let Some(name) = node.child_by_field_name("name") {
                    self.local_types.insert(self.text(name).to_string());
                }
            }
            "method_declaration" | "function_declaration" => self.method(node),
            "formal_parameter" => {
                if let (Some(name), Some(ty)) = (
                    node.child_by_field_name("name"),
                    node.child_by_field_name("type"),
                ) {
                    self.declare(self.text(name), self.text(ty));
                }
            }
            "local_variable_declaration" | "field_declaration" | "constant_declaration" => {
                let ty = node
                    .child_by_field_name("type")
                    .map_or("", |t| self.text(t));
                for declarator in named(node) {
                    if declarator.kind() != "variable_declarator" {
                        continue;
                    }
                    let Some(name) = declarator.child_by_field_name("name") else {
                        continue;
                    };
                    self.declare(self.text(name), ty);
                    if ty == "String" && node.kind() != "local_variable_declaration" {
                        if let Some(value) = declarator.child_by_field_name("value") {
                            self.constant(self.text(name), self.text(value));
                        }
                    }
                }
            }
            "method_invocation" => {
                let name = node.child_by_field_name("name").map(|n| self.text(n));
                if name == Some("send") {
                    if let Some(object) = node.child_by_field_name("object") {
                        let argument = node
                            .child_by_field_name("arguments")
                            .and_then(|a| a.named_child(0));
                        self.send(node, self.short(object), argument);
                    }
                }
            }
            "parameter" | "class_parameter" | "variable_declaration" if !self.java => {
                let parts = named(node);
                let Some(at) = parts.iter().position(|c| c.kind() == "identifier") else {
                    return;
                };
                let name = self.text(parts[at]);
                if let Some(ty) = parts.get(at + 1).filter(|c| c.kind().ends_with("_type")) {
                    self.declare(name, self.text(*ty));
                }
            }
            "property_declaration" if !self.java => {
                if let Some((left, right)) = self.short(node).split_once('=') {
                    if left.split_whitespace().any(|w| w == "const") {
                        let name = left.split(':').next().unwrap_or("");
                        if let Some(name) = name.split_whitespace().last() {
                            self.constant(name, right.trim());
                        }
                    }
                }
            }
            "call_expression" if !self.java => {
                let Some((callee, argument)) = super::axon::kotlin_call(node, self.source) else {
                    return;
                };
                if let Some(receiver) = self.short(callee).strip_suffix(".send") {
                    let receiver: String = receiver
                        .chars()
                        .filter(|c| !c.is_whitespace() && *c != '?')
                        .collect();
                    self.send(node, &receiver, argument);
                }
            }
            _ => {}
        }
    }

    fn finish(self) -> ScsSource {
        let mut out = ScsSource::default();
        let types = Types {
            imports: &self.imports,
            local: &self.local_types,
            kotlin: !self.java,
        };
        for bean in &self.beans {
            let Some(arity) = types.arity(&bean.returned) else {
                continue;
            };
            let name = match &bean.explicit {
                None => Some(bean.method.clone()),
                Some(Name::Literal(literal)) => Some(literal.clone()),
                // A constant's value is configuration-like: the stricter rule.
                Some(Name::Reference(path)) => {
                    self.reference(path).filter(|v| constant_is_a_name("", v))
                }
                Some(Name::Unreadable) => None,
            };
            let (Some((inputs, outputs)), Some(name)) = (arity, name.filter(|n| identifier(n)))
            else {
                out.beans_unread += 1;
                continue;
            };
            out.sites.push(ScsSite {
                line: bean.at.0,
                line_end: bean.at.1,
                kind: ScsSiteKind::Bean {
                    name: CompactStr::new(name),
                    inputs,
                    outputs,
                },
            });
        }
        let bridge_imported = self
            .imports
            .single
            .values()
            .any(|p| p == "org.springframework.cloud.stream.function.StreamBridge")
            || self
                .imports
                .wildcard
                .iter()
                .any(|w| w == "org.springframework.cloud.stream.function");
        for ((line, line_end), pending, name) in &self.named {
            match pending {
                Pending::Bridge(receiver)
                    if !bridge_imported
                        || !self.bridges.get(receiver).copied().unwrap_or(false) =>
                {
                    continue;
                }
                Pending::Output(receiver) if !self.is_binding_source(receiver) => continue,
                _ => {}
            }
            let value = match name {
                Name::Literal(value) => Some(value.clone()),
                Name::Reference(path) => self.reference(path),
                Name::Unreadable => None,
            };
            // A refused value never reaches the parse cache.
            let Some(value) = value.filter(|v| identifier(v) && constant_is_a_name("", v)) else {
                out.unresolved += 1;
                continue;
            };
            let value = CompactStr::new(value);
            out.sites.push(ScsSite {
                line: *line,
                line_end: *line_end,
                kind: match pending {
                    Pending::Listener => ScsSiteKind::Listener { binding: value },
                    Pending::SendTo => ScsSiteKind::SendTo { binding: value },
                    Pending::Bridge(_) | Pending::Output(_) => {
                        ScsSiteKind::Bridge { target: value }
                    }
                },
            });
        }
        out.sites.sort_by_key(|s| (s.line, s.line_end));
        out.dropped = out.sites.len().saturating_sub(MAX_SCS_SITES_PER_FILE) as u32;
        out.sites.truncate(MAX_SCS_SITES_PER_FILE);
        out
    }

    /// Whether `receiver` is declared, everywhere, as the framework `Source` or `Processor`.
    fn is_binding_source(&self, receiver: &str) -> bool {
        let Some(Some(ty)) = self.declared.get(receiver) else {
            return false;
        };
        ["Source", "Processor"].into_iter().any(|t| {
            self.imports
                .is(ty, "org.springframework.cloud.stream.messaging", t)
        })
    }

    fn reference(&self, path: &str) -> Option<String> {
        if let Some((owner, member)) = path.rsplit_once('.') {
            let framework = ["Sink", "Source", "Processor"].into_iter().any(|t| {
                self.imports
                    .is(owner, "org.springframework.cloud.stream.messaging", t)
            });
            if framework {
                return match member {
                    "INPUT" => Some("input".to_string()),
                    "OUTPUT" => Some("output".to_string()),
                    _ => None,
                };
            }
            // Another type's constant is not this file's.
            if !self.local_types.contains(last_segment(owner)) {
                return None;
            }
        }
        self.constants.get(last_segment(path)).cloned().flatten()
    }
}

fn name_of(written: &str) -> Name {
    if let Some(inner) = written.strip_prefix('"').and_then(|w| w.strip_suffix('"')) {
        return if inner.contains(['"', '$', '\\']) {
            Name::Unreadable
        } else {
            Name::Literal(inner.to_string())
        };
    }
    let reference = !written.is_empty()
        && written
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.'));
    if reference {
        Name::Reference(written.to_string())
    } else {
        Name::Unreadable
    }
}

/// Reads the binding sites of a Java (`java`) or Kotlin file. Free for a file that names
/// neither a function type nor Spring Cloud Stream.
pub(crate) fn scan(tree: &Tree, content: &str, java: bool) -> ScsSource {
    if !(content.contains("java.util.function")
        || content.contains("org.springframework.cloud.stream")
        || (!java && content.contains("@Bean")))
    {
        return ScsSource::default();
    }
    let mut reader = Reader {
        source: content.as_bytes(),
        java,
        imports: Imports::default(),
        local_types: HashSet::new(),
        bridges: HashMap::new(),
        declared: HashMap::new(),
        constants: HashMap::new(),
        beans: Vec::new(),
        named: Vec::new(),
    };
    let mut cursor = tree.walk();
    'walk: loop {
        reader.visit(cursor.node());
        if cursor.goto_first_child() {
            continue;
        }
        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                break 'walk;
            }
        }
    }
    reader.finish()
}
