//! Kafka Streams sources and sinks, Java and Kotlin (9.0 T30), under the `kafka` broker.
//!
//! | call | receiver | registers |
//! |---|---|---|
//! | `stream` (also a literal collection of names), `table`, `globalTable` | `StreamsBuilder` | a consumer per name |
//! | `to` | `KStream` | a producer |
//! | `through` | `KStream` | a producer and a consumer: the topic is the user's, written then read back |
//!
//! `repartition` registers nothing: its topic is internal, created and named by Kafka Streams.
//! `to(TopicNameExtractor)` is dynamic and registers nothing.
//!
//! Gate: the file imports `org.apache.kafka.streams`, and the receiver is a `StreamsBuilder` or
//! a `KStream` by its declared type (imported from there, hidden by no type of the file) or by a
//! chain of DSL calls ([`step`]) that visibly starts from one, or from a `KTable` or a grouped
//! stream. `list.stream()`, jOOQ's `table(..)` or a Reactor `to(..)` have no such receiver.
//!
//! A name is a plain string literal, a same-file string constant (Java `final String` field,
//! Kotlin top-level, `object` or class `val`) that `member_consts::constant_is_a_name` accepts,
//! or a Java `@Value("${key}")` field or parameter declared `String` (T23 decides its default).
//! Anything else registers nothing: no name is guessed.
//!
//! Not read: lambda parameters without a type (`Branched.withConsumer(s -> s.to("x"))`, Kotlin
//! `it`), implicit receivers (`apply { to("x") }`), array elements of `branch(..)`, methods
//! returning a stream, inherited fields, `addGlobalStore`, the Processor API `Topology`.
//!
//! Bounds: the walk is iterative, a chain is followed [`MAX_CHAIN`] calls, a file keeps
//! [`MAX_DECLARED_NAMES`] declarations and [`MAX_JVM_BROKER_SITES_PER_FILE`] sites; past any of
//! them the file is counted in `IndexHealth::files_jvm_brokers_capped`.

use super::{FileIndex, MAX_JVM_BROKER_SITES_PER_FILE};
use mesh_core::member_consts::constant_is_a_name;
use mesh_core::{Broker, CompactStr, ContractNode, FilePath, NodeKind, RepoId};
use std::collections::{HashMap, HashSet};
use tree_sitter::{Node, Tree};

const PACKAGE: &str = "org.apache.kafka.streams";
/// DSL calls of one receiver chain that are followed.
const MAX_CHAIN: usize = 128;
/// Declarations one file keeps.
const MAX_DECLARED_NAMES: usize = 16_384;

/// What an expression is, as far as the Streams DSL goes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Builder,
    Stream,
    Table,
    /// Grouped, windowed and co-grouped streams: only an aggregation leads out of them.
    Grouped,
}

/// The DSL type a call on `kind` returns; `None` for a call that leaves the DSL or is unknown.
fn step(kind: Kind, method: &str) -> Option<Kind> {
    use Kind::*;
    Some(match (kind, method) {
        (Builder, "stream") => Stream,
        (Builder, "table") => Table,
        (
            Stream,
            "filter"
            | "filterNot"
            | "selectKey"
            | "map"
            | "mapValues"
            | "flatMap"
            | "flatMapValues"
            | "peek"
            | "merge"
            | "through"
            | "repartition"
            | "join"
            | "leftJoin"
            | "outerJoin"
            | "transform"
            | "transformValues"
            | "flatTransform"
            | "flatTransformValues"
            | "process"
            | "processValues",
        ) => Stream,
        (Stream, "toTable") => Table,
        (Stream, "groupBy" | "groupByKey") | (Table, "groupBy") => Grouped,
        (
            Table,
            "filter" | "filterNot" | "mapValues" | "join" | "leftJoin" | "outerJoin"
            | "transformValues" | "suppress",
        ) => Table,
        (Table, "toStream") => Stream,
        (Grouped, "windowedBy" | "cogroup") => Grouped,
        (Grouped, "count" | "reduce" | "aggregate") => Table,
        _ => return None,
    })
}

/// The kind a type of `org.apache.kafka.streams` stands for, and its package.
fn lib_type(simple: &str) -> Option<(Kind, &'static str)> {
    const KSTREAM: &str = "org.apache.kafka.streams.kstream";
    Some(match simple {
        "StreamsBuilder" => (Kind::Builder, PACKAGE),
        "KStream" => (Kind::Stream, KSTREAM),
        "KTable" => (Kind::Table, KSTREAM),
        "KGroupedStream"
        | "KGroupedTable"
        | "TimeWindowedKStream"
        | "SessionWindowedKStream"
        | "CogroupedKStream" => (Kind::Grouped, KSTREAM),
        _ => return None,
    })
}

/// What a variable of the file holds.
#[derive(Clone, Default)]
struct Binding {
    kind: Option<Kind>,
    /// The topic name a constant or `@Value` field stands for.
    name: Option<String>,
}

struct Frame {
    node: usize,
    /// A class, object or file body (`this.x` reads the nearest one).
    type_body: bool,
    names: HashMap<String, Binding>,
}

struct Site {
    producer: bool,
    key: String,
    lines: (usize, usize),
    via: &'static str,
}

/// The Kafka Streams facts of a file, read off its tree.
#[derive(Default)]
pub(crate) struct Scan {
    sites: Vec<Site>,
    capped: bool,
}

/// A call with a receiver or a bare one, and its first argument.
struct Call<'t> {
    receiver: Option<Node<'t>>,
    name: Node<'t>,
    argument: Option<Node<'t>>,
}

struct Reader<'s> {
    source: &'s [u8],
    java: bool,
    /// Simple name -> package of a single-type import.
    imports: HashMap<String, String>,
    wildcards: Vec<String>,
    /// Types the file declares: they hide an imported class of the same name.
    local_types: HashSet<String>,
    /// `Owner.NAME` -> the constant a type of the file declares.
    qualified: HashMap<String, Option<String>>,
    placeholders: HashMap<String, String>,
    scopes: Vec<Frame>,
    declared: usize,
    found: Scan,
}

fn named(node: Node) -> Vec<Node> {
    let mut cursor = node.walk();
    let children = node
        .named_children(&mut cursor)
        .filter(|c| !c.is_extra())
        .collect();
    children
}

fn child_of<'t>(node: Node<'t>, kind: &str) -> Option<Node<'t>> {
    named(node).into_iter().find(|c| c.kind() == kind)
}

/// Iterative pre-order walk; `visit(node, true)` is called again when `node` is left.
fn walk<'t>(tree: &'t Tree, mut visit: impl FnMut(Node<'t>, bool)) {
    let mut cursor = tree.walk();
    loop {
        visit(cursor.node(), false);
        if cursor.goto_first_child() {
            continue;
        }
        loop {
            visit(cursor.node(), true);
            if cursor.goto_next_sibling() {
                break;
            }
            if !cursor.goto_parent() {
                return;
            }
        }
    }
}

/// Reads the Kafka Streams facts of a Java (`java`) or Kotlin file. Free for a file that does
/// not name `org.apache.kafka.streams`.
pub(crate) fn scan(tree: &Tree, content: &str, java: bool) -> Scan {
    if !content.contains(PACKAGE) {
        return Scan::default();
    }
    let mut reader = Reader {
        source: content.as_bytes(),
        java,
        imports: HashMap::new(),
        wildcards: Vec::new(),
        local_types: HashSet::new(),
        qualified: HashMap::new(),
        placeholders: if java && content.contains("@Value(") {
            super::java::JavaExtractor::value_placeholder_fields(content)
        } else {
            HashMap::new()
        },
        scopes: Vec::new(),
        declared: 0,
        found: Scan::default(),
    };
    walk(tree, |node, leaving| {
        if !leaving {
            reader.prepare(node);
        }
    });
    let imported = reader
        .imports
        .values()
        .chain(&reader.wildcards)
        .any(|p| p == PACKAGE || p.starts_with("org.apache.kafka.streams."));
    if !imported {
        return Scan::default();
    }
    walk(tree, |node, leaving| {
        if !leaving {
            reader.enter(node);
        } else if reader.scopes.last().is_some_and(|f| f.node == node.id()) {
            reader.scopes.pop();
        }
    });
    let mut found = reader.found;
    if found.sites.len() > MAX_JVM_BROKER_SITES_PER_FILE {
        found.sites.truncate(MAX_JVM_BROKER_SITES_PER_FILE);
        found.capped = true;
    }
    found
}

/// `name` with every `${KEY}` replaced by a plain letter: a configuration key is not a value, so
/// the secret check reads only the text written around it.
fn outside_placeholders(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut rest = name;
    while let Some(start) = rest.find("${") {
        let Some(end) = rest[start..].find('}') else {
            break;
        };
        out.push_str(&rest[..start]);
        out.push('k');
        rest = &rest[start + end + 1..];
    }
    out.push_str(rest);
    out
}

impl<'s> Reader<'s> {
    fn text(&self, node: Node) -> &'s str {
        node.utf8_text(self.source).unwrap_or("")
    }

    /// First pass: imports, the types the file declares and their constants.
    fn prepare(&mut self, node: Node) {
        match node.kind() {
            "import_declaration" | "import" if node.is_named() => {
                let mut words = self.text(node).split_whitespace().skip(1);
                let mut path = words.next().unwrap_or("").trim_end_matches(';');
                if path == "static" {
                    return;
                }
                // Kotlin `import a.B as C` and Java `a.b . *` are left unread.
                if words.next() == Some("as") {
                    return;
                }
                path = path.trim();
                if let Some(package) = path.strip_suffix(".*") {
                    self.wildcards.push(package.to_string());
                } else if let Some((package, simple)) = path.rsplit_once('.') {
                    self.imports.insert(simple.to_string(), package.to_string());
                }
            }
            "class_declaration"
            | "interface_declaration"
            | "enum_declaration"
            | "record_declaration"
            | "object_declaration" => {
                let Some(owner) = node.child_by_field_name("name") else {
                    return;
                };
                let owner = self.text(owner);
                self.local_types.insert(owner.to_string());
                let Some(body) = node
                    .child_by_field_name("body")
                    .or_else(|| child_of(node, "class_body"))
                else {
                    return;
                };
                for member in self.members(body) {
                    for (name, binding) in self.constants(member) {
                        if self.qualified.len() < MAX_DECLARED_NAMES {
                            self.qualified
                                .insert(format!("{owner}.{name}"), binding.name);
                        } else {
                            self.found.capped = true;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    /// The members of a type or file body; a Kotlin `companion object`'s are its owner's.
    fn members<'t>(&self, body: Node<'t>) -> Vec<Node<'t>> {
        let mut out = Vec::new();
        for member in named(body) {
            match member.kind() {
                "companion_object" => {
                    if let Some(inner) = child_of(member, "class_body") {
                        out.extend(named(inner));
                    }
                }
                "enum_body_declarations" => out.extend(named(member)),
                _ => out.push(member),
            }
        }
        out
    }

    /// The `(name, binding)` pairs of a member that is a Java field or a Kotlin property.
    fn constants(&mut self, member: Node) -> Vec<(&'s str, Binding)> {
        match member.kind() {
            "field_declaration" | "constant_declaration" => self.java_variables(member, true),
            "property_declaration" => child_of(member, "variable_declaration")
                .and_then(|v| self.kotlin_variable(v, true))
                .into_iter()
                .collect(),
            _ => Vec::new(),
        }
    }

    /// The kind a written type stands for. A collection, future or array of a DSL type is not
    /// one.
    fn kind_of_type(&self, mut node: Node) -> Option<Kind> {
        if matches!(node.kind(), "generic_type" | "nullable_type") {
            node = node.named_child(0)?;
        }
        let written: String = match node.kind() {
            "type_identifier" => self.text(node).to_string(),
            "scoped_type_identifier" => self.text(node).split_whitespace().collect(),
            "user_type" => named(node)
                .into_iter()
                .filter(|c| c.kind() == "identifier")
                .map(|c| self.text(c))
                .collect::<Vec<_>>()
                .join("."),
            _ => return None,
        };
        self.lib_class(&written)
    }

    /// The kind of the class written as `written` (simple or fully qualified).
    fn lib_class(&self, written: &str) -> Option<Kind> {
        if let Some((package, simple)) = written.rsplit_once('.') {
            let (kind, expected) = lib_type(simple)?;
            return (package == expected).then_some(kind);
        }
        let (kind, expected) = lib_type(written)?;
        if self.local_types.contains(written) {
            return None;
        }
        let ours = match self.imports.get(written) {
            Some(package) => package == expected,
            None => self.wildcards.iter().any(|w| w == expected),
        };
        ours.then_some(kind)
    }

    fn java_variables(&mut self, declaration: Node, member: bool) -> Vec<(&'s str, Binding)> {
        let ty = declaration.child_by_field_name("type");
        let modifiers = child_of(declaration, "modifiers").map_or("", |m| self.text(m));
        let constant = declaration.kind() == "constant_declaration"
            || modifiers.split_whitespace().any(|w| w == "final");
        let injected = modifiers.contains("@Value(");
        let mut cursor = declaration.walk();
        let declarators: Vec<Node> = declaration
            .children_by_field_name("declarator", &mut cursor)
            .collect();
        let mut out = Vec::new();
        for declarator in declarators {
            let Some(name) = declarator.child_by_field_name("name") else {
                continue;
            };
            let name = self.text(name);
            let value = declarator.child_by_field_name("value");
            let written = ty.map_or("", |t| self.text(t));
            let kind = if written == "var" {
                value.and_then(|v| self.kind_of(v))
            } else {
                ty.and_then(|t| self.kind_of_type(t))
            };
            let topic = if !member || !matches!(written, "String" | "java.lang.String") {
                None
            } else if injected {
                self.placeholders.get(name).cloned()
            } else {
                value
                    .filter(|_| constant)
                    .and_then(|v| self.literal(v))
                    .filter(|v| constant_is_a_name(name, v))
            };
            out.push((name, Binding { kind, name: topic }));
        }
        out
    }

    /// A Kotlin `variable_declaration`: its declared type wins over its initializer.
    fn kotlin_variable(&mut self, node: Node, member: bool) -> Option<(&'s str, Binding)> {
        let parts = named(node);
        let name = parts.first().filter(|c| c.kind() == "identifier")?;
        let name = self.text(*name);
        let ty = parts
            .get(1)
            .copied()
            .filter(|c| matches!(c.kind(), "user_type" | "nullable_type"));
        let property = node.parent().filter(|p| p.kind() == "property_declaration");
        let value = property.and_then(|p| {
            let siblings = named(p);
            let at = siblings.iter().position(|c| c.id() == node.id())?;
            siblings
                .get(at + 1)
                .copied()
                .filter(|v| !matches!(v.kind(), "getter" | "setter" | "property_delegate"))
        });
        let kind = match ty {
            Some(t) => self.kind_of_type(t),
            None => value.and_then(|v| self.kind_of(v)),
        };
        let read_only = property.is_some_and(|p| {
            let mut cursor = p.walk();
            let found = p.children(&mut cursor).any(|c| c.kind() == "val");
            found
        });
        let topic = value
            .filter(|_| member && read_only)
            .and_then(|v| self.literal(v))
            .filter(|v| constant_is_a_name(name, v));
        Some((name, Binding { kind, name: topic }))
    }

    fn bind(&mut self, name: &str, binding: Binding) {
        if self.declared >= MAX_DECLARED_NAMES {
            self.found.capped = true;
            return;
        }
        if let Some(frame) = self.scopes.last_mut() {
            self.declared += 1;
            frame.names.insert(name.to_string(), binding);
        }
    }

    fn lookup(&self, name: &str) -> Option<&Binding> {
        self.scopes.iter().rev().find_map(|f| f.names.get(name))
    }

    /// `this.name`: the nearest type body's.
    fn lookup_member(&self, name: &str) -> Option<&Binding> {
        self.scopes
            .iter()
            .rev()
            .find(|f| f.type_body)
            .and_then(|f| f.names.get(name))
    }

    fn enter(&mut self, node: Node) {
        let kind = node.kind();
        let type_body = matches!(
            kind,
            "program" | "source_file" | "class_body" | "interface_body" | "enum_body"
        );
        if type_body
            || matches!(
                kind,
                "class_declaration"
                    | "record_declaration"
                    | "method_declaration"
                    | "constructor_declaration"
                    | "function_declaration"
                    | "secondary_constructor"
                    | "anonymous_function"
                    | "block"
                    | "constructor_body"
                    | "switch_block"
                    | "lambda_expression"
                    | "lambda_literal"
                    | "for_statement"
                    | "enhanced_for_statement"
                    | "catch_clause"
                    | "catch_block"
                    | "try_with_resources_statement"
            )
        {
            self.scopes.push(Frame {
                node: node.id(),
                type_body,
                names: HashMap::new(),
            });
        }
        if type_body {
            // Members are visible before their declaration.
            for member in self.members(node) {
                for (name, binding) in self.constants(member) {
                    self.bind(name, binding);
                }
            }
        }
        match kind {
            "local_variable_declaration" => {
                for (name, binding) in self.java_variables(node, false) {
                    self.bind(name, binding);
                }
            }
            "formal_parameter"
            | "catch_formal_parameter"
            | "enhanced_for_statement"
            | "resource" => {
                let ty = node.child_by_field_name("type");
                if let Some(name) = node.child_by_field_name("name") {
                    let name = self.text(name);
                    let written = ty.map_or("", |t| self.text(t));
                    let injected = matches!(written, "String" | "java.lang.String")
                        && child_of(node, "modifiers")
                            .is_some_and(|m| self.text(m).contains("@Value("));
                    let binding = Binding {
                        kind: ty.and_then(|t| self.kind_of_type(t)),
                        name: injected
                            .then(|| self.placeholders.get(name).cloned())
                            .flatten(),
                    };
                    self.bind(name, binding);
                }
            }
            "lambda_expression" => {
                if let Some(parameters) = node.child_by_field_name("parameters") {
                    let untyped = match parameters.kind() {
                        "identifier" => vec![parameters],
                        "inferred_parameters" => named(parameters),
                        _ => Vec::new(),
                    };
                    for name in untyped {
                        self.bind(self.text(name), Binding::default());
                    }
                }
            }
            "lambda_literal" => self.bind("it", Binding::default()),
            "parameter" | "class_parameter" => {
                let parts = named(node);
                if let Some(at) = parts.iter().position(|c| c.kind() == "identifier") {
                    let binding = Binding {
                        kind: parts.get(at + 1).and_then(|t| self.kind_of_type(*t)),
                        name: None,
                    };
                    self.bind(self.text(parts[at]), binding);
                }
            }
            "variable_declaration" => {
                // A property of a type or file body is bound when its body is entered.
                let member = node
                    .parent()
                    .and_then(|p| p.parent())
                    .is_some_and(|g| matches!(g.kind(), "class_body" | "source_file"));
                if !member {
                    if let Some((name, binding)) = self.kotlin_variable(node, false) {
                        self.bind(name, binding);
                    }
                }
            }
            "method_invocation" | "call_expression" => self.site(node),
            _ => {}
        }
    }

    /// `node` as a call. A Kotlin trailing lambda after `f(..)` wraps that call in another.
    fn call<'t>(&self, mut node: Node<'t>) -> Option<Call<'t>> {
        if node.kind() == "method_invocation" {
            return Some(Call {
                receiver: node.child_by_field_name("object"),
                name: node.child_by_field_name("name")?,
                argument: node
                    .child_by_field_name("arguments")
                    .and_then(|a| named(a).into_iter().next()),
            });
        }
        if node.kind() != "call_expression" {
            return None;
        }
        if child_of(node, "value_arguments").is_none() {
            let inner = node.named_child(0)?;
            if inner.kind() == "call_expression" {
                node = inner;
            }
        }
        let argument = child_of(node, "value_arguments")
            .and_then(|a| child_of(a, "value_argument"))
            .and_then(|a| named(a).into_iter().next_back());
        let callee = node.named_child(0)?;
        let (receiver, name) = match callee.kind() {
            "navigation_expression" => {
                let parts = named(callee);
                (Some(*parts.first()?), *parts.last()?)
            }
            "identifier" => (None, callee),
            _ => return None,
        };
        Some(Call {
            receiver,
            name,
            argument,
        })
    }

    /// `this.x` or `Owner.x` as `(owner node, member node)`.
    fn access<'t>(&self, node: Node<'t>) -> Option<(Node<'t>, Node<'t>)> {
        match node.kind() {
            "field_access" => Some((
                node.child_by_field_name("object")?,
                node.child_by_field_name("field")?,
            )),
            "navigation_expression" => {
                let parts = named(node);
                (parts.len() == 2).then(|| (parts[0], parts[1]))
            }
            _ => None,
        }
    }

    /// What `node` evaluates to: its chain is walked down to a declared variable or a new
    /// `StreamsBuilder`, then replayed through [`step`].
    fn kind_of(&mut self, mut node: Node) -> Option<Kind> {
        let mut methods: Vec<&str> = Vec::new();
        let mut kind = loop {
            if methods.len() > MAX_CHAIN {
                self.found.capped = true;
                return None;
            }
            if let Some(call) = self.call(node) {
                match call.receiver {
                    Some(receiver) => {
                        methods.push(self.text(call.name));
                        node = receiver;
                        continue;
                    }
                    // Kotlin `StreamsBuilder()`.
                    None if !self.java => {
                        break self
                            .lib_class(self.text(call.name))
                            .filter(|k| *k == Kind::Builder)?
                    }
                    None => return None,
                }
            }
            match node.kind() {
                "parenthesized_expression" => node = node.named_child(0)?,
                "identifier" => break self.lookup(self.text(node))?.kind?,
                "object_creation_expression" => {
                    break self
                        .kind_of_type(node.child_by_field_name("type")?)
                        .filter(|k| *k == Kind::Builder)?
                }
                "field_access" | "navigation_expression" => {
                    let (owner, member) = self.access(node)?;
                    if !matches!(owner.kind(), "this" | "this_expression") {
                        return None;
                    }
                    break self.lookup_member(self.text(member))?.kind?;
                }
                _ => return None,
            }
        };
        for method in methods.into_iter().rev() {
            kind = step(kind, method)?;
        }
        Some(kind)
    }

    /// The content of a plain string literal: no escape, text block or Kotlin interpolation.
    fn literal(&self, node: Node) -> Option<String> {
        if node.kind() != "string_literal" {
            return None;
        }
        let text = self.text(node);
        if text.starts_with("\"\"\"") || text.contains('\\') || (!self.java && text.contains('$')) {
            return None;
        }
        Some(text.strip_prefix('"')?.strip_suffix('"')?.to_string())
    }

    /// The topic name `node` shows.
    fn topic(&self, node: Node) -> Option<String> {
        let name = match node.kind() {
            "string_literal" => self.literal(node),
            "identifier" => self.lookup(self.text(node))?.name.clone(),
            _ => {
                let (owner, member) = self.access(node)?;
                let member = self.text(member);
                if matches!(owner.kind(), "this" | "this_expression") {
                    self.lookup_member(member)?.name.clone()
                } else if owner.kind() == "identifier" && self.lookup(self.text(owner)).is_none() {
                    let key = format!("{}.{member}", self.text(owner));
                    self.qualified.get(&key)?.clone()
                } else {
                    None
                }
            }
        }?;
        // Usable is judged without a placeholder's default, which may be anything.
        let bare = mesh_core::config_values::strip_placeholder_defaults(&name);
        // A connection string or a token written where a topic goes never reaches the graph.
        let usable = !bare.is_empty()
            && !bare.contains("#{")
            && !bare.chars().any(char::is_whitespace)
            && mesh_core::member_consts::name_is_printable(&outside_placeholders(&bare));
        usable.then_some(name)
    }

    /// The names of `builder.stream(..)`'s literal collection (`List.of(..)`, `listOf(..)`).
    fn collection(&self, node: Node) -> Vec<String> {
        let Some(call) = self.call(node) else {
            return Vec::new();
        };
        let owner = call.receiver.map(|r| self.text(r));
        let literal = matches!(
            (owner, self.text(call.name)),
            (Some("List" | "Set"), "of")
                | (Some("Arrays"), "asList")
                | (Some("Collections"), "singletonList" | "singleton")
                | (None, "listOf" | "setOf" | "mutableListOf" | "arrayListOf")
        );
        let arguments = if self.java {
            node.child_by_field_name("arguments")
        } else {
            child_of(node, "value_arguments")
        };
        let Some(arguments) = arguments.filter(|_| literal) else {
            return Vec::new();
        };
        named(arguments)
            .into_iter()
            .map(|a| match a.kind() {
                "value_argument" => a.named_child(0).unwrap_or(a),
                _ => a,
            })
            .filter_map(|a| self.topic(a))
            .collect()
    }

    fn site(&mut self, node: Node) {
        // The wrapper of a Kotlin trailing lambda is not a second call.
        if node.kind() == "call_expression" && child_of(node, "value_arguments").is_none() {
            return;
        }
        let Some(Call {
            receiver: Some(receiver),
            name,
            argument: Some(argument),
        }) = self.call(node)
        else {
            return;
        };
        let (via, wanted, roles): (&'static str, Kind, &[bool]) = match self.text(name) {
            "stream" => ("stream", Kind::Builder, &[false]),
            "table" => ("table", Kind::Builder, &[false]),
            "globalTable" => ("globalTable", Kind::Builder, &[false]),
            "to" => ("to", Kind::Stream, &[true]),
            "through" => ("through", Kind::Stream, &[true, false]),
            _ => return,
        };
        if self.kind_of(receiver) != Some(wanted) {
            return;
        }
        let mut keys: Vec<String> = self.topic(argument).into_iter().collect();
        if keys.is_empty() && via == "stream" {
            keys = self.collection(argument);
            keys.sort();
            keys.dedup();
        }
        let lines = (name.start_position().row + 1, node.end_position().row + 1);
        for key in keys {
            for &producer in roles {
                if self.found.sites.len() > MAX_JVM_BROKER_SITES_PER_FILE {
                    return;
                }
                self.found.sites.push(Site {
                    producer,
                    key: key.clone(),
                    lines,
                    via,
                });
            }
        }
    }
}

/// Registers a [`Scan`] in `out`: a node on each call, under the `kafka` broker.
pub(crate) fn apply(scan: Scan, out: &mut FileIndex, file_path: &FilePath, repo_id: RepoId) {
    out.jvm_brokers_capped |= scan.capped;
    if scan.sites.is_empty() {
        return;
    }
    let package = match out.nodes.first() {
        Some(node) => node.package.clone(),
        None => mesh_core::detect_service_package(file_path, None),
    };
    for site in scan.sites {
        let key = CompactStr::new(&site.key);
        out.nodes.push(ContractNode {
            id: 0,
            name: key.clone(),
            kind: NodeKind::EventStream,
            file_path: file_path.clone(),
            line_start: site.lines.0,
            line_end: site.lines.1,
            package: package.clone(),
            repo_id,
            signature: Some(CompactStr::new(format!("kafka-streams {}", site.via))),
            docstring: None,
        });
        let index = out.nodes.len() - 1;
        out.node_brokers.push((index, Broker::Kafka));
        if site.producer {
            out.producer_brokers
                .push((out.producers.len(), Broker::Kafka));
            out.producers.push((index, key));
        } else {
            out.consumer_brokers
                .push((out.consumers.len(), Broker::Kafka));
            out.consumers.push((index, key));
        }
    }
}
