//! Axon Framework messages in Java and Kotlin (9.0 ticket T27).
//!
//! As for Spring application events (`inproc_java`), the "topic" is the message class, by its
//! simple name, recorded under [`Broker::InProc`]. Events and commands are both topics;
//! queries (`@QueryHandler`, `QueryGateway`) are not.
//!
//! - consumers: a function or constructor annotated `@CommandHandler`, `@EventHandler`,
//!   `@EventSourcingHandler` or `@SagaEventHandler`: the annotation's `payloadType`, else the
//!   class of the first parameter (`EventMessage<T>` reads as `T`). A handler routed by
//!   `commandName` is not read: its name is not the class.
//! - producers: `apply(E(..))` imported from `AggregateLifecycle` or the Axon Kotlin extension,
//!   `AggregateLifecycle.apply(..)`, and `send` / `sendAndWait` / `publish` on a name the file
//!   declares as an Axon `*Gateway` or `*EventBus`. `asEventMessage(..)` is looked through.
//!
//! Everything is gated on `org.axonframework` imports. A variable argument is read only through
//! a binding of the same function (its constructed class, else its declared type); anything
//! else registers nothing: no name is ever guessed.
//!
//! The walk is iterative. Sites past [`MAX_INPROC_SITES_PER_FILE`] are dropped and the file is
//! counted in `IndexHealth::files_inproc_capped`.

use super::{FileIndex, MAX_INPROC_SITES_PER_FILE};
use mesh_core::{Broker, CompactStr, ContractNode, FilePath, NodeKind, RepoId};
use std::collections::{HashMap, HashSet};
use tree_sitter::{Node, Tree};

const AXON: &str = "org.axonframework.";

/// Handler annotations, each with the packages whose wildcard import declares it.
const HANDLERS: &[(&str, &[&str])] = &[
    (
        "CommandHandler",
        &[
            "org.axonframework.commandhandling",
            "org.axonframework.messaging.commandhandling.annotation",
        ],
    ),
    (
        "EventHandler",
        &[
            "org.axonframework.eventhandling",
            "org.axonframework.messaging.eventhandling.annotation",
        ],
    ),
    (
        "EventSourcingHandler",
        &[
            "org.axonframework.eventsourcing",
            "org.axonframework.eventsourcing.annotation",
        ],
    ),
    (
        "SagaEventHandler",
        &[
            "org.axonframework.modelling.saga",
            "org.axonframework.eventhandling.saga",
        ],
    ),
];

/// Parameter and variable types that hear or carry anything: they name no message class.
const CATCH_ALL: &[&str] = &[
    "Any",
    "Object",
    "String",
    "Serializable",
    "Message",
    "EventMessage",
    "DomainEventMessage",
    "TrackedEventMessage",
    "CommandMessage",
    "var",
    // containers and futures: `List<E> batch; gateway.send(batch)` does not send a message called `List`
    "Array",
    "ArrayDeque",
    "ArrayList",
    "Collection",
    "CompletableFuture",
    "Deque",
    "Flux",
    "Future",
    "HashMap",
    "HashSet",
    "Iterable",
    "Iterator",
    "LinkedHashMap",
    "LinkedList",
    "List",
    "Map",
    "Mono",
    "MutableList",
    "MutableMap",
    "MutableSet",
    "Optional",
    "Queue",
    "Sequence",
    "Set",
    "Stream",
];

/// Message envelopes: `EventMessage<T>` is a `T`.
const ENVELOPES: &[&str] = &[
    "EventMessage",
    "DomainEventMessage",
    "TrackedEventMessage",
    "CommandMessage",
];

/// Calls that wrap their first argument, the payload, in a message.
const WRAPPERS: &[&str] = &[
    "asEventMessage",
    "asCommandMessage",
    "GenericEventMessage",
    "GenericCommandMessage",
];

/// Wrapper layers one argument is unwrapped through.
const MAX_UNWRAP: usize = 4;

/// A receiver or callee longer than this is no name. It also keeps a long call chain, whose
/// every link holds the whole chain before it, from costing a quadratic read.
const MAX_NAME_BYTES: usize = 256;

fn text<'s>(node: Node, source: &'s [u8]) -> &'s str {
    node.utf8_text(source).unwrap_or("")
}

fn lines(node: Node) -> (usize, usize) {
    (node.start_position().row + 1, node.end_position().row + 1)
}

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

fn starts_upper(s: &str) -> bool {
    s.chars().next().is_some_and(char::is_uppercase)
}

/// The imports of a file, read off its tree.
#[derive(Default)]
struct Imports {
    /// Local name (the alias, if any) -> imported path.
    single: HashMap<String, String>,
    /// Packages or types of `import a.b.*`.
    wildcard: Vec<String>,
    /// Local names under which Axon's `apply` is callable without a receiver.
    apply: HashSet<String>,
}

impl Imports {
    fn add(&mut self, declaration: &str, java: bool) {
        let mut words = declaration.trim_end_matches(';').split_whitespace().skip(1);
        let Some(mut path) = words.next() else {
            return;
        };
        let is_static = java && path == "static";
        if is_static {
            let Some(next) = words.next() else {
                return;
            };
            path = next;
        }
        let alias = match (words.next(), words.next()) {
            (Some("as"), Some(alias)) => Some(alias),
            _ => None,
        };
        // Java imports a method only statically; Kotlin has one import form.
        let imports_members = is_static || !java;
        let axon_apply = |owner: &str| {
            owner.starts_with(AXON)
                && (last_segment(owner.trim_end_matches(".Companion")) == "AggregateLifecycle"
                    || owner.starts_with("org.axonframework.extensions.kotlin"))
        };
        if let Some(package) = path.strip_suffix(".*") {
            if imports_members && axon_apply(package) {
                self.apply.insert("apply".to_string());
            }
            self.wildcard.push(package.to_string());
            return;
        }
        let local = alias.unwrap_or_else(|| last_segment(path));
        if let Some((owner, "apply")) = path.rsplit_once('.') {
            if imports_members && axon_apply(owner) {
                self.apply.insert(local.to_string());
            }
        }
        self.single.insert(local.to_string(), path.to_string());
    }

    /// The Axon handler annotation `written` (simple, aliased or qualified) stands for.
    fn handler(&self, written: &str, local_types: &HashSet<String>) -> Option<&'static str> {
        let full = if written.contains('.') {
            Some(written)
        } else {
            self.single.get(written).map(String::as_str)
        };
        match full {
            Some(path) => HANDLERS
                .iter()
                .find(|(name, _)| path.starts_with(AXON) && last_segment(path) == *name)
                .map(|(name, _)| *name),
            None => HANDLERS
                .iter()
                .find(|(name, packages)| {
                    *name == written
                        && !local_types.contains(written)
                        && self.wildcard.iter().any(|w| packages.contains(&w.as_str()))
                })
                .map(|(name, _)| *name),
        }
    }

    /// Whether the type `written` is an Axon command gateway, event gateway or event bus.
    fn is_bus_type(&self, written: &str) -> bool {
        let full = if written.contains('.') {
            Some(written)
        } else {
            self.single.get(written).map(String::as_str)
        };
        let name = last_segment(full.unwrap_or(written));
        if !(name.ends_with("Gateway") || name.ends_with("EventBus")) || name.contains("Query") {
            return false;
        }
        match full {
            Some(path) => path.starts_with(AXON),
            None => self.wildcard.iter().any(|w| {
                w.starts_with(AXON) && matches!(last_segment(w), "gateway" | "eventhandling")
            }),
        }
    }

    /// Whether `written` is Axon's `AggregateLifecycle`.
    fn is_lifecycle(&self, written: &str) -> bool {
        let full = self.single.get(written).map_or(written, String::as_str);
        full.starts_with(AXON) && last_segment(full) == "AggregateLifecycle"
    }
}

/// A scope of the walk. Only bindings of the enclosing function are visible to a call.
struct Frame {
    node: usize,
    /// A function: the lookup stops after it.
    function: bool,
    /// A class or file body: its properties are not "in the same function".
    type_body: bool,
    /// Name -> the message class it holds, `None` when no class is visible.
    names: HashMap<String, Option<String>>,
}

fn frame_of(kind: &str) -> Option<(bool, bool)> {
    match kind {
        "method_declaration"
        | "constructor_declaration"
        | "compact_constructor_declaration"
        | "function_declaration"
        | "secondary_constructor"
        | "anonymous_function"
        | "getter"
        | "setter" => Some((true, false)),
        "program" | "source_file" | "class_declaration" | "object_declaration"
        | "record_declaration" | "enum_declaration" | "class_body" | "interface_body"
        | "enum_body" | "enum_class_body" => Some((false, true)),
        "block"
        | "constructor_body"
        | "switch_block"
        | "lambda_expression"
        | "lambda_literal"
        | "for_statement"
        | "enhanced_for_statement"
        | "catch_clause"
        | "catch_block"
        | "try_with_resources_statement"
        | "when_expression" => Some((false, false)),
        _ => None,
    }
}

fn lookup(scopes: &[Frame], name: &str) -> Option<String> {
    for frame in scopes.iter().rev() {
        if frame.type_body {
            return None;
        }
        if let Some(class) = frame.names.get(name) {
            return class.clone();
        }
        if frame.function {
            return None;
        }
    }
    None
}

fn bind(scopes: &mut [Frame], name: &str, class: Option<String>) {
    if let Some(frame) = scopes.last_mut().filter(|f| !f.type_body) {
        frame.names.insert(name.to_string(), class);
    }
}

/// One fact before it becomes a node.
struct Site {
    class: String,
    lines: (usize, usize),
    /// A consumer's `(first line, name)` of its function; `None` for a producer.
    handler: Option<(usize, String)>,
    signature: String,
}

/// What a producer call still depends on once every declaration of the file is read.
enum Gate {
    /// The receiver name must be declared as an Axon bus.
    Bus(String),
    /// A bare `apply` under this local name: no function of the file may shadow it.
    BareApply(String),
    /// `AggregateLifecycle.apply`.
    Open,
}

/// The Axon facts of a file, read off its tree.
#[derive(Default)]
pub(crate) struct Scan {
    sites: Vec<Site>,
    capped: bool,
}

struct Reader<'s> {
    source: &'s [u8],
    java: bool,
    imports: Imports,
    scopes: Vec<Frame>,
    /// Declared name -> whether every declaration of it in the file is an Axon bus.
    buses: HashMap<String, bool>,
    local_types: HashSet<String>,
    type_parameters: HashSet<String>,
    /// Names of the functions the file declares.
    own_functions: HashSet<String>,
    consumers: Vec<Site>,
    publishes: Vec<(Gate, Site)>,
}

/// Reads the Axon facts of a Java (`java`) or Kotlin file. Free for a file that does not
/// name `org.axonframework`.
pub(crate) fn scan(tree: &Tree, content: &str, java: bool) -> Scan {
    if !content.contains("org.axonframework") {
        return Scan::default();
    }
    let mut reader = Reader {
        source: content.as_bytes(),
        java,
        imports: Imports::default(),
        scopes: Vec::new(),
        buses: HashMap::new(),
        local_types: HashSet::new(),
        type_parameters: HashSet::new(),
        own_functions: HashSet::new(),
        consumers: Vec::new(),
        publishes: Vec::new(),
    };
    let mut cursor = tree.walk();
    'walk: loop {
        let node = cursor.node();
        if let Some((function, type_body)) = frame_of(node.kind()) {
            reader.scopes.push(Frame {
                node: node.id(),
                function,
                type_body,
                names: HashMap::new(),
            });
        }
        reader.visit(node);
        if cursor.goto_first_child() {
            continue;
        }
        loop {
            if reader
                .scopes
                .last()
                .is_some_and(|f| f.node == cursor.node().id())
            {
                reader.scopes.pop();
            }
            if cursor.goto_next_sibling() {
                break;
            }
            if !cursor.goto_parent() {
                break 'walk;
            }
        }
    }
    reader.finish()
}

impl<'s> Reader<'s> {
    fn text(&self, node: Node) -> &'s str {
        text(node, self.source)
    }

    fn finish(self) -> Scan {
        let Reader {
            buses,
            local_types,
            type_parameters,
            own_functions,
            mut consumers,
            publishes,
            ..
        } = self;
        // A generic parameter names no class.
        consumers.retain(|s| !type_parameters.contains(&s.class) || local_types.contains(&s.class));
        let mut sites = consumers;
        sites.extend(publishes.into_iter().filter_map(|(gate, site)| {
            let known = match &gate {
                Gate::Bus(name) => buses.get(name).copied().unwrap_or(false),
                Gate::BareApply(name) => !own_functions.contains(name),
                Gate::Open => true,
            };
            known.then_some(site)
        }));
        sites.sort_by(|a, b| (a.lines, &a.class).cmp(&(b.lines, &b.class)));
        let capped = sites.len() > MAX_INPROC_SITES_PER_FILE;
        sites.truncate(MAX_INPROC_SITES_PER_FILE);
        Scan { sites, capped }
    }

    fn visit(&mut self, node: Node) {
        match node.kind() {
            "import_declaration" | "import" if node.is_named() => {
                let declaration = self.text(node);
                self.imports.add(declaration, self.java);
            }
            "class_declaration"
            | "interface_declaration"
            | "record_declaration"
            | "object_declaration" => {
                if let Some(name) = node.child_by_field_name("name") {
                    self.local_types.insert(self.text(name).to_string());
                }
            }
            "type_parameter" => {
                if let Some(name) = named(node)
                    .into_iter()
                    .find(|c| matches!(c.kind(), "identifier" | "type_identifier"))
                {
                    self.type_parameters.insert(self.text(name).to_string());
                }
            }
            "method_declaration" | "function_declaration" => {
                if let Some(name) = node.child_by_field_name("name") {
                    let name = self.text(name);
                    self.own_functions.insert(name.to_string());
                    self.handlers(node, name);
                }
            }
            "constructor_declaration" | "secondary_constructor" | "primary_constructor" => {
                self.handlers(node, "constructor");
            }
            // Java declarations.
            "formal_parameter" | "catch_formal_parameter" | "enhanced_for_statement" => {
                let ty = node.child_by_field_name("type");
                if let Some(name) = node.child_by_field_name("name") {
                    self.declare(self.text(name), ty, None);
                }
            }
            "local_variable_declaration" | "field_declaration" => {
                let ty = node.child_by_field_name("type");
                for declarator in named(node) {
                    if declarator.kind() != "variable_declarator" {
                        continue;
                    }
                    if let Some(name) = declarator.child_by_field_name("name") {
                        let value = declarator.child_by_field_name("value");
                        self.declare(self.text(name), ty, value);
                    }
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
                        self.declare(self.text(name), None, None);
                    }
                }
            }
            "assignment_expression" | "assignment" => self.reassign(node),
            "method_invocation" => self.java_call(node),
            // Kotlin declarations.
            "lambda_literal" => bind(&mut self.scopes, "it", None),
            "parameter" | "class_parameter" | "catch_block" => {
                let parts = named(node);
                let name = parts.iter().position(|c| c.kind() == "identifier");
                if let Some(at) = name {
                    let ty = parts.get(at + 1).copied().filter(|c| is_kotlin_type(*c));
                    self.declare(self.text(parts[at]), ty, None);
                }
            }
            "variable_declaration" => {
                let parts = named(node);
                let Some(name) = parts.first().filter(|c| c.kind() == "identifier") else {
                    return;
                };
                let ty = parts.get(1).copied().filter(|c| is_kotlin_type(*c));
                // The initializer of `val x = ..` is the sibling after the declaration.
                let value = node
                    .parent()
                    .filter(|p| p.kind() == "property_declaration")
                    .and_then(|p| {
                        let siblings = named(p);
                        let at = siblings.iter().position(|c| c.id() == node.id())?;
                        siblings.get(at + 1).copied()
                    })
                    .filter(|v| !matches!(v.kind(), "getter" | "setter" | "property_delegate"));
                self.declare(self.text(*name), ty, value);
            }
            "call_expression" | "binary_expression" => self.kotlin_publish(node),
            _ => {}
        }
    }

    /// Records a declaration: the class a variable holds (constructed, else declared) and
    /// whether its type is an Axon bus.
    fn declare(&mut self, name: &str, ty: Option<Node>, value: Option<Node>) {
        let bus = ty
            .and_then(|t| self.written_type(t))
            .is_some_and(|t| self.imports.is_bus_type(&t));
        let entry = self.buses.entry(name.to_string()).or_insert(bus);
        *entry &= bus;
        let constructed = value.and_then(|v| self.payload(v));
        let class = constructed.or_else(|| ty.and_then(|t| self.message_class(t)));
        bind(&mut self.scopes, name, class);
    }

    /// A variable assigned again no longer has one visible class.
    fn reassign(&mut self, node: Node) {
        let Some(left) = node.child_by_field_name("left") else {
            return;
        };
        if left.kind() != "identifier" {
            return;
        }
        let name = self.text(left);
        for frame in self.scopes.iter_mut().rev() {
            if frame.type_body {
                return;
            }
            if let Some(class) = frame.names.get_mut(name) {
                *class = None;
                return;
            }
        }
    }

    /// A type node as written without type arguments or nullability (`a.b.C`).
    fn written_type(&self, mut node: Node) -> Option<String> {
        for _ in 0..MAX_UNWRAP {
            match node.kind() {
                "nullable_type" => node = child_of(node, "user_type")?,
                "generic_type" => node = node.named_child(0)?,
                "user_type" => {
                    let parts: Vec<&str> = named(node)
                        .into_iter()
                        .filter(|c| c.kind() == "identifier")
                        .map(|c| self.text(c))
                        .collect();
                    return (!parts.is_empty()).then(|| parts.join("."));
                }
                "type_identifier" | "scoped_type_identifier" => {
                    return Some(self.text(node).to_string())
                }
                _ => return None,
            }
        }
        None
    }

    /// The message class a type node names: its simple name, envelopes looked through.
    fn message_class(&self, mut node: Node) -> Option<String> {
        for _ in 0..MAX_UNWRAP {
            let written = self.written_type(node)?;
            let name = last_segment(&written);
            if ENVELOPES.contains(&name) {
                if node.kind() == "nullable_type" {
                    node = child_of(node, "user_type")?;
                }
                let arguments = child_of(node, "type_arguments")?;
                let first = arguments.named_child(0)?;
                node = if first.kind() == "type_projection" {
                    first.named_child(0)?
                } else {
                    first
                };
                continue;
            }
            return (!CATCH_ALL.contains(&name)).then(|| name.to_string());
        }
        None
    }

    /// The class of the message an argument expression carries, when the file shows it.
    fn payload(&self, mut node: Node) -> Option<String> {
        for _ in 0..MAX_UNWRAP {
            match node.kind() {
                "identifier" => return lookup(&self.scopes, self.text(node)),
                "object_creation_expression" => {
                    let class = node.child_by_field_name("type")?;
                    let written = self.written_type(class)?;
                    if !WRAPPERS.contains(&last_segment(&written)) {
                        return self.message_class(class);
                    }
                    node = node.child_by_field_name("arguments")?.named_child(0)?;
                }
                "method_invocation" => {
                    let name = self.text(node.child_by_field_name("name")?);
                    if !WRAPPERS.contains(&name) {
                        return None;
                    }
                    node = node.child_by_field_name("arguments")?.named_child(0)?;
                }
                "call_expression" | "binary_expression" if !self.java => {
                    let (callee, argument) = kotlin_call(node, self.source)?;
                    let path = self.dotted(callee)?;
                    let name = last_segment(&path);
                    if WRAPPERS.contains(&name) {
                        node = argument?;
                        continue;
                    }
                    // A constructor: `Created(..)` or `Outer.Created(..)`.
                    let constructs = path.split('.').all(starts_upper);
                    return (constructs && !CATCH_ALL.contains(&name)).then(|| name.to_string());
                }
                _ => return None,
            }
        }
        None
    }

    /// `a`, `a.b.c` or `this.a` as written, when the expression is only names.
    fn dotted(&self, node: Node) -> Option<String> {
        if node.end_byte() - node.start_byte() > MAX_NAME_BYTES {
            return None;
        }
        let t: String = self
            .text(node)
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '?')
            .collect();
        t.chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '.')
            .then_some(t)
    }

    fn java_call(&mut self, call: Node) {
        let (Some(name), Some(arguments)) = (
            call.child_by_field_name("name"),
            call.child_by_field_name("arguments"),
        ) else {
            return;
        };
        let name = self.text(name);
        let receiver = match call.child_by_field_name("object") {
            Some(object) => match self.dotted(object) {
                Some(path) => Some(path),
                None => return,
            },
            None => None,
        };
        let argument = arguments.named_child(0);
        self.publish(call, receiver.as_deref(), name, argument);
    }

    fn kotlin_publish(&mut self, node: Node) {
        if self.java {
            return;
        }
        let Some((callee, argument)) = kotlin_call(node, self.source) else {
            return;
        };
        let Some(path) = self.dotted(callee) else {
            return;
        };
        match path.rsplit_once('.') {
            Some((receiver, name)) => self.publish(node, Some(receiver), name, argument),
            None => self.publish(node, None, &path, argument),
        }
    }

    fn publish(&mut self, call: Node, receiver: Option<&str>, name: &str, argument: Option<Node>) {
        let (gate, signature) = match receiver {
            None if self.imports.apply.contains(name) => {
                (Gate::BareApply(name.to_string()), "axon apply".to_string())
            }
            Some(r) if name == "apply" && self.imports.is_lifecycle(r) => {
                (Gate::Open, "axon AggregateLifecycle.apply".to_string())
            }
            Some(r) if matches!(name, "send" | "sendAndWait" | "publish") => {
                let r = r.strip_prefix("this.").unwrap_or(r);
                if r.contains('.') {
                    return;
                }
                (Gate::Bus(r.to_string()), format!("axon {r}.{name}"))
            }
            _ => return,
        };
        let Some(class) = argument.and_then(|a| self.payload(a)) else {
            return;
        };
        let site = Site {
            class,
            lines: lines(call),
            handler: None,
            signature,
        };
        self.publishes.push((gate, site));
    }

    /// The consumers an annotated function or constructor registers.
    fn handlers(&mut self, function: Node, name: &str) {
        let Some(modifiers) = child_of(function, "modifiers") else {
            return;
        };
        let mut found: Vec<(String, &'static str)> = Vec::new();
        for annotation in named(modifiers) {
            if !matches!(annotation.kind(), "annotation" | "marker_annotation") {
                continue;
            }
            // Java: `name` + `arguments`. Kotlin: a type, or a type applied to arguments.
            let (written, arguments) = if self.java {
                (
                    annotation
                        .child_by_field_name("name")
                        .map(|n| self.text(n).to_string()),
                    annotation.child_by_field_name("arguments"),
                )
            } else {
                match child_of(annotation, "constructor_invocation") {
                    Some(call) => (
                        child_of(call, "user_type").and_then(|t| self.written_type(t)),
                        child_of(call, "value_arguments"),
                    ),
                    None => (
                        child_of(annotation, "user_type").and_then(|t| self.written_type(t)),
                        None,
                    ),
                }
            };
            let Some(handler) = written.and_then(|w| self.imports.handler(&w, &self.local_types))
            else {
                continue;
            };
            let mut payload_type = None;
            let mut routed_by_name = false;
            for argument in arguments.map(named).unwrap_or_default() {
                let Some((key, value)) = self.text(argument).split_once('=') else {
                    continue;
                };
                match key.trim() {
                    "commandName" | "eventName" => routed_by_name = true,
                    "payloadType" => {
                        let value = value.trim();
                        let value = value
                            .strip_suffix(".class")
                            .or_else(|| value.strip_suffix("::class"))
                            .unwrap_or("");
                        let class = last_segment(value.trim());
                        if !class.is_empty() && !CATCH_ALL.contains(&class) {
                            payload_type = Some(class.to_string());
                        }
                    }
                    _ => {}
                }
            }
            if routed_by_name {
                continue;
            }
            if let Some(class) = payload_type.or_else(|| self.first_parameter_class(function)) {
                found.push((class, handler));
            }
        }
        found.sort();
        found.dedup_by(|a, b| a.0 == b.0);
        for (class, handler) in found {
            self.consumers.push(Site {
                class,
                lines: lines(function),
                handler: Some((function.start_position().row + 1, name.to_string())),
                signature: format!("axon @{handler}"),
            });
        }
    }

    fn first_parameter_class(&self, function: Node) -> Option<String> {
        if self.java {
            let parameters = function.child_by_field_name("parameters")?;
            let first = child_of(parameters, "formal_parameter")?;
            return self.message_class(first.child_by_field_name("type")?);
        }
        let first = match child_of(function, "function_value_parameters") {
            Some(parameters) => child_of(parameters, "parameter")?,
            None => child_of(child_of(function, "class_parameters")?, "class_parameter")?,
        };
        self.message_class(named(first).into_iter().find(|c| is_kotlin_type(*c))?)
    }
}

fn is_kotlin_type(node: Node) -> bool {
    matches!(node.kind(), "user_type" | "nullable_type")
}

/// `(callee, first value argument)` of a Kotlin call. The grammar reads a call with explicit
/// type arguments, `f<T>(x)`, as the comparison `(f < T) > (x)`: that shape is a call too.
pub(super) fn kotlin_call<'t>(
    node: Node<'t>,
    source: &[u8],
) -> Option<(Node<'t>, Option<Node<'t>>)> {
    let operator = |n: Node| {
        n.child_by_field_name("operator")
            .map_or("", |o| text(o, source))
            .to_string()
    };
    match node.kind() {
        "call_expression" => {
            let arguments = child_of(node, "value_arguments")?;
            let first = child_of(arguments, "value_argument")
                .and_then(|a| named(a).into_iter().next_back());
            Some((node.named_child(0)?, first))
        }
        "binary_expression" if operator(node) == ">" => {
            let left = node.child_by_field_name("left")?;
            let right = node.child_by_field_name("right")?;
            if left.kind() != "binary_expression"
                || operator(left) != "<"
                || right.kind() != "parenthesized_expression"
            {
                return None;
            }
            Some((left.child_by_field_name("left")?, right.named_child(0)))
        }
        _ => None,
    }
}

/// Registers a [`Scan`] in `out`, whose `nodes` the language extractor has already filled. A
/// handler is its function's own node (a constructor, which has none, gets one); a producer is
/// a node at the call site.
pub(crate) fn apply(scan: Scan, out: &mut FileIndex, file_path: &FilePath, repo_id: RepoId) {
    out.inproc_capped |= scan.capped;
    if scan.sites.is_empty() {
        return;
    }
    let package = match out.nodes.first() {
        Some(node) => node.package.clone(),
        None => mesh_core::detect_service_package(file_path, None),
    };
    let mut methods: HashMap<(usize, String), usize> = out
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| ((n.line_start, n.name.to_string()), i))
        .collect();
    for site in scan.sites {
        let owner = site.handler.as_ref().and_then(|h| methods.get(h).copied());
        let index = match owner {
            Some(index) => index,
            None => {
                out.nodes.push(ContractNode {
                    id: 0,
                    name: CompactStr::new(&site.class),
                    kind: NodeKind::EventStream,
                    file_path: file_path.clone(),
                    line_start: site.lines.0,
                    line_end: site.lines.1,
                    package: package.clone(),
                    repo_id,
                    signature: Some(CompactStr::new(&site.signature)),
                    docstring: None,
                });
                let index = out.nodes.len() - 1;
                out.node_brokers.push((index, Broker::InProc));
                index
            }
        };
        let topic = CompactStr::new(&site.class);
        if let Some(handler) = site.handler {
            // A constructor with two message classes keeps one node per class.
            if handler.1 != "constructor" {
                methods.insert(handler, index);
            }
            out.consumer_brokers
                .push((out.consumers.len(), Broker::InProc));
            out.consumers.push((index, topic));
        } else {
            out.producer_brokers
                .push((out.producers.len(), Broker::InProc));
            out.producers.push((index, topic));
        }
    }
}
