//! The topic a Spring Kafka call writes, read from the declarations of its own file (ticket 72).
//!
//! `kafkaTemplate.send(record)` and `new TopicPartition(topic, ..)` take a topic that is rarely a
//! literal at the call: a field of the class, a local of the method, or a parameter a helper
//! method passes on. [`TopicScope::topic_arg`] follows those, and only those, to a string literal
//! the file pins:
//!
//! - a `@Value("${key}")` field or parameter (its placeholder, resolved when the index is folded);
//! - a string field or constant of the class, declared once, that nothing in the class assigns,
//!   on a class whose fields are not bound at runtime (`@ConfigurationProperties`, Lombok
//!   `@Setter` / `@Data`) and that carries no `@Value` / `@Autowired` of its own;
//! - a local of the method declared once, with an initializer, assigned nowhere;
//! - the topic of the `ProducerRecord` (or the string) a same-class helper of that name and arity
//!   returns, with its parameters replaced by the call's arguments, at most [`MAX_HOPS`] helpers deep.
//!
//! Everything else names nothing. Every search is bounded; a search that is cut refuses.
//! Facts are computed once per class and once per method, never per call.

use super::java::JavaExtractor;
use std::collections::{HashMap, HashSet};
use tree_sitter::Node;

/// Nodes one walk of a method or class visits at most; a walk that is cut refuses.
const MAX_NODES: usize = 200_000;
/// Helper methods followed (`send(record)` -> `buildRecord(topic)`).
const MAX_HOPS: usize = 2;
/// Indirections followed in one argument (locals, record constructors, helper calls).
const MAX_STEPS: usize = 8;

/// Annotations that bind a field at runtime: its initializer is not the value it holds.
const FIELD_BOUND: &[&str] = &["Value", "Autowired", "Inject", "Resource", "Setter"];
/// Annotations that bind every non-final field of a class at runtime.
const CLASS_BOUND: &[&str] = &["ConfigurationProperties", "Setter", "Data"];

fn last_segment(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name).trim()
}

/// The simple names of the annotations of a declaration's `modifiers`.
pub(super) fn annotation_names<'s>(decl: Node, source: &'s [u8]) -> Vec<&'s str> {
    let mut cursor = decl.walk();
    let Some(modifiers) = decl.children(&mut cursor).find(|c| c.kind() == "modifiers") else {
        return Vec::new();
    };
    let mut inner = modifiers.walk();
    modifiers
        .children(&mut inner)
        .filter(|c| matches!(c.kind(), "annotation" | "marker_annotation"))
        .filter_map(|c| c.child_by_field_name("name"))
        .filter_map(|n| n.utf8_text(source).ok())
        .map(last_segment)
        .collect()
}

fn has_modifier_word(decl: Node, word: &str, source: &[u8]) -> bool {
    let mut cursor = decl.walk();
    let found = decl
        .children(&mut cursor)
        .find(|c| c.kind() == "modifiers")
        .and_then(|m| m.utf8_text(source).ok())
        .is_some_and(|t| t.split_whitespace().any(|w| w == word));
    found
}

/// The name an assignment writes: `x = ..` or `this.x = ..` (any receiver: a same-named field of
/// another object is conservatively the same name).
fn assigned_name<'s>(assignment: Node, source: &'s [u8]) -> Option<&'s str> {
    let left = assignment.child_by_field_name("left")?;
    let target = if left.kind() == "field_access" {
        left.child_by_field_name("field")?
    } else {
        left
    };
    target.utf8_text(source).ok()
}

/// What one method declares and does, from one walk of its tree.
#[derive(Default)]
pub(super) struct MethodFacts<'t> {
    /// Every name the method declares (parameters, locals, lambda parameters, `catch` and
    /// pattern variables, loop variables) -> (times declared, the initializer when it is a local).
    decls: HashMap<String, (usize, Option<Node<'t>>)>,
    /// Names assigned anywhere in the method.
    assigned: HashSet<String>,
    /// The expressions of the method's own `return` statements (not of a lambda or a local class).
    returns: Vec<Node<'t>>,
    /// The names of its own parameters, in order.
    params: Vec<String>,
    /// The walk was cut: nothing is known about the names.
    capped: bool,
}

impl<'t> MethodFacts<'t> {
    pub(super) fn of(method: Node<'t>, source: &[u8]) -> MethodFacts<'t> {
        let mut facts = MethodFacts::default();
        let text = |n: Node| n.utf8_text(source).unwrap_or("").to_string();
        if let Some(list) = method.child_by_field_name("parameters") {
            let mut cursor = list.walk();
            facts.params = list
                .named_children(&mut cursor)
                .filter(|p| matches!(p.kind(), "formal_parameter" | "spread_parameter"))
                .filter_map(|p| {
                    let mut inner = p.walk();
                    let declarator = p
                        .named_children(&mut inner)
                        .find(|c| c.kind() == "variable_declarator");
                    p.child_by_field_name("name")
                        .or_else(|| declarator.and_then(|d| d.child_by_field_name("name")))
                })
                .map(text)
                .collect();
        }
        let declare = |facts: &mut MethodFacts<'t>, name: String, init: Option<Node<'t>>| {
            let entry = facts.decls.entry(name).or_insert((0, None));
            entry.0 += 1;
            entry.1 = init;
        };
        let mut seen = 0;
        let mut stack: Vec<(Node<'t>, bool)> = vec![(method, false)];
        while let Some((n, nested)) = stack.pop() {
            seen += 1;
            if seen > MAX_NODES {
                facts.capped = true;
                break;
            }
            let mut inside = nested;
            match n.kind() {
                "formal_parameter"
                | "catch_formal_parameter"
                | "enhanced_for_statement"
                | "resource" => {
                    if let Some(name) = n.child_by_field_name("name") {
                        declare(&mut facts, text(name), None);
                    }
                }
                "variable_declarator" => {
                    if let Some(name) = n.child_by_field_name("name") {
                        declare(&mut facts, text(name), n.child_by_field_name("value"));
                    }
                }
                "lambda_expression" => {
                    inside = true;
                    if let Some(params) = n.child_by_field_name("parameters") {
                        if params.kind() == "identifier" {
                            declare(&mut facts, text(params), None);
                        } else if params.kind() == "inferred_parameters" {
                            let mut cursor = params.walk();
                            for p in params.named_children(&mut cursor) {
                                if p.kind() == "identifier" {
                                    declare(&mut facts, text(p), None);
                                }
                            }
                        }
                    }
                }
                "class_body" => inside = true,
                // `x instanceof Foo f`, `case Foo f ->`
                "instanceof_expression" => {
                    if let Some(name) = n.child_by_field_name("name") {
                        declare(&mut facts, text(name), None);
                    }
                }
                "type_pattern" => {
                    let last = n.named_child(n.named_child_count().saturating_sub(1));
                    if let Some(name) = last.filter(|l| l.kind() == "identifier") {
                        declare(&mut facts, text(name), None);
                    }
                }
                "assignment_expression" => {
                    if let Some(name) = assigned_name(n, source) {
                        facts.assigned.insert(name.to_string());
                    }
                }
                "return_statement" if !nested => {
                    facts.returns.extend(n.named_child(0));
                }
                _ => {}
            }
            let mut cursor = n.walk();
            let children: Vec<Node<'t>> = n.named_children(&mut cursor).collect();
            stack.extend(children.into_iter().rev().map(|c| (c, inside)));
        }
        facts
    }

    /// The names the method declares (a bare one of them is not a field of the class).
    pub(super) fn names(&self) -> HashSet<String> {
        self.decls.keys().cloned().collect()
    }
}

/// A field of a class.
struct FieldFacts {
    /// Declarators of that name in the class body.
    count: usize,
    /// The string literal it is initialized with.
    literal: Option<String>,
    is_final: bool,
    /// An annotation binds it at runtime.
    bound: bool,
}

/// What a class declares, from one walk of its tree.
pub(super) struct ClassFacts<'t> {
    fields: HashMap<String, FieldFacts>,
    /// Names assigned anywhere in the class (nested types included).
    assigned: HashSet<String>,
    /// The class binds its non-final fields at runtime, or the walk was cut.
    runtime_bound: bool,
    /// Its methods by (name, arity), each with its own facts.
    methods: HashMap<(String, usize), Vec<MethodFacts<'t>>>,
}

impl<'t> ClassFacts<'t> {
    pub(super) fn of(class: Node<'t>, source: &[u8]) -> ClassFacts<'t> {
        let mut facts = ClassFacts {
            fields: HashMap::new(),
            assigned: HashSet::new(),
            runtime_bound: annotation_names(class, source)
                .iter()
                .any(|a| CLASS_BOUND.contains(a)),
            methods: HashMap::new(),
        };
        if let Some(body) = class.child_by_field_name("body") {
            let mut cursor = body.walk();
            for member in body.named_children(&mut cursor) {
                match member.kind() {
                    "field_declaration" => facts.add_field(member, source),
                    "method_declaration" => {
                        let name = member
                            .child_by_field_name("name")
                            .and_then(|n| n.utf8_text(source).ok());
                        let arity = member
                            .child_by_field_name("parameters")
                            .map(|p| p.named_child_count());
                        if let (Some(name), Some(arity)) = (name, arity) {
                            facts
                                .methods
                                .entry((name.to_string(), arity))
                                .or_default()
                                .push(MethodFacts::of(member, source));
                        }
                    }
                    _ => {}
                }
            }
        }
        let mut seen = 0;
        let mut stack = vec![class];
        while let Some(n) = stack.pop() {
            seen += 1;
            if seen > MAX_NODES {
                facts.runtime_bound = true;
                break;
            }
            if n.kind() == "assignment_expression" {
                if let Some(name) = assigned_name(n, source) {
                    facts.assigned.insert(name.to_string());
                }
            }
            let mut cursor = n.walk();
            stack.extend(n.named_children(&mut cursor));
        }
        facts
    }

    fn add_field(&mut self, decl: Node<'t>, source: &[u8]) {
        let is_final = has_modifier_word(decl, "final", source);
        let bound = annotation_names(decl, source)
            .iter()
            .any(|a| FIELD_BOUND.contains(a));
        let mut cursor = decl.walk();
        for d in decl.children_by_field_name("declarator", &mut cursor) {
            let Some(name) = d
                .child_by_field_name("name")
                .and_then(|n| n.utf8_text(source).ok())
            else {
                continue;
            };
            let literal = d
                .child_by_field_name("value")
                .and_then(|v| string_literal(v, source));
            let entry = self.fields.entry(name.to_string()).or_insert(FieldFacts {
                count: 0,
                literal: None,
                is_final,
                bound,
            });
            entry.count += 1;
            entry.literal = literal;
            entry.is_final = is_final;
            entry.bound = bound;
        }
    }
}

/// The text of a plain `"..."` literal (no text block, never empty).
fn string_literal(node: Node, source: &[u8]) -> Option<String> {
    if node.kind() != "string_literal" {
        return None;
    }
    node.utf8_text(source)
        .ok()?
        .strip_prefix('"')?
        .strip_suffix('"')
        .filter(|t| !t.is_empty() && !t.starts_with('"'))
        .map(str::to_string)
}

/// What a topic argument is read against: the method it sits in and its class.
pub(super) struct TopicScope<'a, 't> {
    pub(super) source: &'a [u8],
    pub(super) method: &'a MethodFacts<'t>,
    /// The class whose fields a bare name can be (none inside an anonymous class or an enum).
    pub(super) class: Option<&'a ClassFacts<'t>>,
    /// `@Value("${key}")` fields of the class, by name.
    pub(super) fields: &'a HashMap<String, String>,
}

impl<'a, 't> TopicScope<'a, 't> {
    /// The topic a `send` / `ProducerRecord` / `TopicPartition` first argument writes (see the
    /// module doc); `hops` helpers and `steps` indirections deep already.
    pub(super) fn topic_arg(&self, arg: Node<'t>, hops: usize, steps: usize) -> Option<String> {
        if steps > MAX_STEPS {
            return None;
        }
        let text = |n: Node| n.utf8_text(self.source).unwrap_or("");
        match arg.kind() {
            "string_literal" => string_literal(arg, self.source),
            "object_creation_expression" => {
                let first = self.record_topic(arg)?;
                self.topic_arg(first, hops, steps + 1)
            }
            // A bare name declared in the method is that variable, not the field.
            "identifier" => {
                let name = text(arg);
                if self.method.capped {
                    return None;
                }
                match self.method.decls.get(name) {
                    Some((1, Some(init))) if !self.method.assigned.contains(name) => {
                        self.topic_arg(*init, hops, steps + 1)
                    }
                    Some(_) => None,
                    None => self.field_topic(name),
                }
            }
            // `this.name` is always the field.
            "field_access" => {
                let on_this = arg
                    .child_by_field_name("object")
                    .is_some_and(|o| o.kind() == "this");
                let field = arg.child_by_field_name("field")?;
                on_this.then(|| self.field_topic(text(field))).flatten()
            }
            "method_invocation" => self.helper_topic(arg, hops, steps + 1),
            _ => None,
        }
    }

    /// The topic expression of `new ProducerRecord<>(topic, ..)`.
    fn record_topic(&self, new: Node<'t>) -> Option<Node<'t>> {
        (JavaExtractor::created_type(new, self.source) == Some("ProducerRecord"))
            .then(|| new.child_by_field_name("arguments")?.named_child(0))
            .flatten()
    }

    fn field_topic(&self, name: &str) -> Option<String> {
        if let Some(v) = self.fields.get(name) {
            return Some(v.clone());
        }
        // shortcut: a field is read as its literal when nothing in this class assigns it and no
        // annotation binds it; another class could still assign it, upgrade to a type-flow pass
        // if that shows up.
        let class = self.class?;
        let field = class.fields.get(name)?;
        let fixed = field.is_final || !class.runtime_bound;
        (field.count == 1 && fixed && !field.bound && !class.assigned.contains(name))
            .then(|| field.literal.clone())
            .flatten()
    }

    /// `buildRecord(key, value, topic)`: a method of this class (called bare or on `this`, one
    /// declaration of that name and arity) whose `return` is a `ProducerRecord` or a string; a
    /// parameter it passes as the topic is the call's argument at that position, unless the
    /// helper assigns that parameter.
    fn helper_topic(&self, call: Node<'t>, hops: usize, steps: usize) -> Option<String> {
        if hops >= MAX_HOPS {
            return None;
        }
        if call
            .child_by_field_name("object")
            .is_some_and(|o| o.kind() != "this")
        {
            return None;
        }
        let name = call
            .child_by_field_name("name")?
            .utf8_text(self.source)
            .ok()?;
        let list = call.child_by_field_name("arguments")?;
        let mut cursor = list.walk();
        let args: Vec<Node<'t>> = list.named_children(&mut cursor).collect();
        let class = self.class?;
        let candidates = class.methods.get(&(name.to_string(), args.len()))?;
        let [helper] = candidates.as_slice() else {
            return None;
        };
        if helper.capped || helper.params.len() != args.len() {
            return None;
        }
        let inner = TopicScope {
            source: self.source,
            method: helper,
            class: self.class,
            fields: self.fields,
        };
        helper.returns.iter().find_map(|ret| {
            let topic = if ret.kind() == "object_creation_expression" {
                inner.record_topic(*ret)?
            } else {
                *ret
            };
            let param = (topic.kind() == "identifier")
                .then(|| topic.utf8_text(self.source).ok())
                .flatten()
                .and_then(|t| helper.params.iter().position(|p| p == t));
            match param {
                Some(i) if helper.assigned.contains(&helper.params[i]) => None,
                Some(i) => self.topic_arg(args[i], hops + 1, steps + 1),
                None => inner.topic_arg(topic, hops + 1, steps + 1),
            }
        })
    }
}
