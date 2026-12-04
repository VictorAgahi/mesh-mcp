//! Django / Django REST framework view entries (9.0 T104a).
//!
//! A file that imports from `rest_framework` or `django.views` has request entries the route
//! decorators of Flask and FastAPI never show: the verb methods of a view class, the action
//! methods of a ViewSet and `@api_view` functions. Each becomes an `HttpEndpoint` node named
//! `Class.method` (or the function name), so a trace starts there with no mark.
//!
//! Paths live in `urls.py` and are NOT read: the signature is `django-view VERB Name`, which
//! `node_route` never reads as `VERB /path`, so no route query can match a guessed path.
//!
//! shortcut: a base class from another file is not followed (a mixin defined elsewhere is a missed
//! entry, never a false one); widen when a corpus shows it.

use std::collections::HashMap;
use tree_sitter::{Node, Tree};

const VERBS: [&str; 7] = ["get", "post", "put", "patch", "delete", "head", "options"];

/// The view classes of one file. Empty when the file has no `rest_framework` / `django.views`
/// import (a non-web `*View` class is then no entry).
#[derive(Default)]
pub(super) struct DjangoViews {
    /// Class name -> the class is a ViewSet (its `list`, `create`... are entries too).
    classes: HashMap<String, bool>,
    gated: bool,
}

fn is_gate_module(m: &str) -> bool {
    let m = m.trim();
    ["rest_framework", "django.views"]
        .iter()
        .any(|g| m == *g || m.strip_prefix(g).is_some_and(|r| r.starts_with('.')))
}

fn imports_gate(n: Node, source: &[u8]) -> bool {
    if n.kind() == "import_from_statement" {
        return n
            .child_by_field_name("module_name")
            .and_then(|m| m.utf8_text(source).ok())
            .is_some_and(is_gate_module);
    }
    let mut c = n.walk();
    let found = n.named_children(&mut c).any(|child| {
        let name = child.child_by_field_name("name").unwrap_or(child);
        name.utf8_text(source).is_ok_and(is_gate_module)
    });
    found
}

/// `ModelViewSet[Tag]` -> `ModelViewSet`, `generics.ListAPIView` -> `ListAPIView`.
fn base_name(text: &str) -> &str {
    let head = text.split('[').next().unwrap_or(text).trim();
    head.rsplit('.').next().unwrap_or(head)
}

/// The verb a plain string literal spells (`"post"`, `'post'`); `None` for anything else: a prefixed
/// string (`r"post"`, `f"..."`), a triple-quoted one, an enum member, a variable, a call.
fn quoted(n: Node, source: &[u8]) -> Option<String> {
    if n.kind() != "string" {
        return None;
    }
    let t = n.utf8_text(source).ok()?;
    let quote = t.chars().next().filter(|c| matches!(c, '"' | '\''))?;
    let v = t.strip_prefix(quote)?.strip_suffix(quote)?;
    (!v.is_empty() && v.bytes().all(|b| b.is_ascii_alphabetic())).then(|| v.to_ascii_uppercase())
}

/// The verbs of a list or tuple of plain string literals; `None` when any element is not one.
fn verb_list(list: Node, source: &[u8]) -> Option<String> {
    if !matches!(list.kind(), "list" | "tuple") {
        return None;
    }
    let mut c = list.walk();
    let mut verbs = list
        .named_children(&mut c)
        .map(|e| quoted(e, source))
        .collect::<Option<Vec<_>>>()?;
    verbs.sort();
    verbs.dedup();
    (!verbs.is_empty()).then(|| verbs.join(","))
}

/// The verbs a `@action(...)` / `@api_view(...)` decorator declares, read from the `keyword`
/// argument (`methods=` / `http_method_names=`) or else the first positional one (`@action(["post"])`):
/// `GET` when the decorator has no such argument at all, `ALL` when it is not a list of plain
/// string literals.
fn decorator_verbs(dec: Node, source: &[u8], head: &str, keyword: &str) -> Option<String> {
    let expr = dec.named_child(0)?;
    let (func, args) = match expr.kind() {
        "call" => (
            expr.child_by_field_name("function")?,
            expr.child_by_field_name("arguments"),
        ),
        _ => (expr, None),
    };
    let text = func.utf8_text(source).ok()?;
    if text.rsplit('.').next() != Some(head) {
        return None;
    }
    let list = args.and_then(|a| {
        let mut c = a.walk();
        let given: Vec<Node> = a
            .named_children(&mut c)
            .filter(|n| n.kind() != "comment")
            .collect();
        let by_keyword = given.iter().find_map(|arg| {
            let named = (arg.kind() == "keyword_argument")
                .then(|| arg.child_by_field_name("name"))
                .flatten()
                .and_then(|n| n.utf8_text(source).ok());
            (named == Some(keyword))
                .then(|| arg.child_by_field_name("value"))
                .flatten()
        });
        by_keyword.or_else(|| {
            given
                .first()
                .copied()
                .filter(|arg| arg.kind() != "keyword_argument")
        })
    });
    Some(match list {
        None => "GET".to_string(),
        Some(l) => verb_list(l, source).unwrap_or_else(|| "ALL".to_string()),
    })
}

fn viewset_verb(name: &str) -> Option<&'static str> {
    Some(match name {
        "list" | "retrieve" => "GET",
        "create" | "perform_create" => "POST",
        "update" | "perform_update" => "PUT",
        "partial_update" => "PATCH",
        "destroy" | "perform_destroy" => "DELETE",
        _ => return None,
    })
}

impl DjangoViews {
    pub(super) fn scan(tree: &Tree, source: &[u8]) -> Self {
        let mut out = Self::default();
        let mut cur = tree.walk();
        'walk: loop {
            let n = cur.node();
            match n.kind() {
                "import_statement" | "import_from_statement" => {
                    out.gated = out.gated || imports_gate(n, source);
                }
                "class_definition" => out.record_class(n, source),
                _ => {}
            }
            if cur.goto_first_child() {
                continue;
            }
            while !cur.goto_next_sibling() {
                if !cur.goto_parent() {
                    break 'walk;
                }
            }
        }
        if !out.gated {
            out.classes.clear();
        }
        out
    }

    /// A class is a view class when a direct base ends in `View` / `ViewSet` (type arguments
    /// removed) or is a view class of this file already (bases come first in a Python file).
    fn record_class(&mut self, class: Node, source: &[u8]) {
        let Some(name) = class
            .child_by_field_name("name")
            .and_then(|n| n.utf8_text(source).ok())
        else {
            return;
        };
        let Some(bases) = class.child_by_field_name("superclasses") else {
            return;
        };
        let (mut view, mut viewset) = (false, false);
        let mut c = bases.walk();
        for base in bases.named_children(&mut c) {
            if base.kind() == "keyword_argument" {
                continue;
            }
            let Ok(text) = base.utf8_text(source) else {
                continue;
            };
            let b = base_name(text);
            let local = self.classes.get(b).copied();
            viewset |= b.ends_with("ViewSet") || local == Some(true);
            view |= viewset || b.ends_with("View") || local.is_some();
        }
        if view {
            self.classes.insert(name.to_string(), viewset);
        }
    }

    /// `(node name, verbs)` when the `def` is a request entry. `decorators` are its decorator nodes.
    pub(super) fn entry(
        &self,
        func: Node,
        source: &[u8],
        name: &str,
        decorators: &[Node],
    ) -> Option<(String, String)> {
        if !self.gated {
            return None;
        }
        let mut parent = func.parent()?;
        if parent.kind() == "decorated_definition" {
            parent = parent.parent()?;
        }
        let class = (parent.kind() == "block")
            .then(|| parent.parent())
            .flatten()
            .filter(|c| c.kind() == "class_definition")
            .and_then(|c| c.child_by_field_name("name"))
            .and_then(|n| n.utf8_text(source).ok());
        let Some(class) = class else {
            if parent.kind() == "block" {
                return None;
            }
            let verbs = decorators
                .iter()
                .find_map(|d| decorator_verbs(*d, source, "api_view", "http_method_names"))?;
            return Some((name.to_string(), verbs));
        };
        let viewset = *self.classes.get(class)?;
        let verb = VERBS
            .contains(&name)
            .then(|| name.to_ascii_uppercase())
            .or_else(|| {
                viewset_verb(name)
                    .filter(|_| viewset || name.starts_with("perform_"))
                    .map(str::to_string)
            })
            .or_else(|| {
                decorators
                    .iter()
                    .find_map(|d| decorator_verbs(*d, source, "action", "methods"))
            })?;
        Some((format!("{class}.{name}"), verb))
    }
}
