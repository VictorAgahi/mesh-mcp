//! Django signals (9.0 T104d), read once for both Python extractors so that the nodes (`python.rs`)
//! and the entry references (`py_calls.rs`) agree on the line of every site: the row of the
//! `connect` / `send` attribute token.
//!
//! - `@receiver(sig, sender=M)` / `@receiver([a, b])`: a consumer of the topic `sig` (its last name
//!   segment) on the decorated function. `sender=` is shown in the node signature, never in the
//!   topic: an unfiltered receiver listens to every sender.
//! - `X.send(sender=..)` / `X.send_robust(sender=..)`: a producer of the topic `X`.
//! - `X.connect(h, ..)`: a consumer site at the `connect` token, anchored on the function `h` names
//!   (`CallFacts::entry_refs`), not on the function that registers it.
//!
//! Everything is gated by an import from `django`, plus the exact call shape, plus a receiver that
//! names a signal (a Django built-in, one imported from `django` or a `signals` module, one
//! assigned `Signal(..)` in the file): `sqlite3.connect(path)` is none. Model signals
//! (`post_save`, ...) are sent by Django itself: their receivers have no producer in user code and
//! none is invented.
//!
//! shortcut: a name imported from a `signals` module is taken for a signal whatever it is, and a
//! `send` without `sender=` as a keyword is not read; prove the name from its definition or a
//! corpus if either shows false sites.

use std::collections::HashSet;
use tree_sitter::{Node, Tree};

/// Parameters of Django's `Signal.connect`: any other keyword is no signal registration.
const CONNECT_KEYWORDS: [&str; 4] = ["receiver", "sender", "weak", "dispatch_uid"];

/// Django's own signals (`django.db.models.signals`, `django.core.signals`, `django.contrib.auth`,
/// `django.db.backends`, `django.test.signals`, `django.db.migrations`...): known by name wherever
/// they were imported from.
const BUILTIN_SIGNALS: [&str; 19] = [
    "pre_init",
    "post_init",
    "pre_save",
    "post_save",
    "pre_delete",
    "post_delete",
    "m2m_changed",
    "class_prepared",
    "pre_migrate",
    "post_migrate",
    "request_started",
    "request_finished",
    "got_request_exception",
    "setting_changed",
    "template_rendered",
    "connection_created",
    "user_logged_in",
    "user_logged_out",
    "user_login_failed",
];

/// What a Python file says about Django signals: whether it imports from `django`, and the names
/// that stand for a signal (so that `sqlite3.connect(path)` or `sock.connect(addr)` in a Django
/// file is not a signal registration).
#[derive(Default)]
pub(super) struct Signals {
    django: bool,
    /// Names bound by an import from `django.*`, from a module path with a `signals` segment, or
    /// importing a module called `signals`.
    imported: HashSet<String>,
    /// Names assigned `= Signal(..)` in the file.
    defined: HashSet<String>,
}

fn is_django(m: &str) -> bool {
    let m = m.trim();
    m == "django" || m.strip_prefix("django").is_some_and(|r| r.starts_with('.'))
}

fn has_signals_segment(m: &str) -> bool {
    m.split('.').any(|seg| seg == "signals")
}

impl Signals {
    pub(super) fn scan(tree: &Tree, source: &[u8]) -> Self {
        let mut out = Self::default();
        let mut cur = tree.walk();
        'walk: loop {
            let n = cur.node();
            match n.kind() {
                "import_from_statement" => {
                    let module = n
                        .child_by_field_name("module_name")
                        .and_then(|m| m.utf8_text(source).ok())
                        .unwrap_or_default();
                    let django = is_django(module);
                    out.django |= django;
                    let from_signals = django || has_signals_segment(module);
                    let mut c = n.walk();
                    for name in n.children_by_field_name("name", &mut c) {
                        let (orig, local) = match name.kind() {
                            "aliased_import" => (
                                name.child_by_field_name("name"),
                                name.child_by_field_name("alias"),
                            ),
                            _ => (Some(name), Some(name)),
                        };
                        let text = |n: Option<Node>| n.and_then(|n| n.utf8_text(source).ok());
                        if let Some(local) = text(local) {
                            if from_signals || text(orig) == Some("signals") {
                                out.imported.insert(local.to_string());
                            }
                        }
                    }
                }
                "import_statement" => {
                    let mut c = n.walk();
                    for name in n.named_children(&mut c) {
                        let (orig, local) = match name.kind() {
                            "aliased_import" => (
                                name.child_by_field_name("name"),
                                name.child_by_field_name("alias"),
                            ),
                            _ => (Some(name), Some(name)),
                        };
                        let text = |n: Option<Node>| n.and_then(|n| n.utf8_text(source).ok());
                        let module = text(orig).unwrap_or_default();
                        out.django |= is_django(module);
                        // `import django.dispatch` binds `django`; `import a.signals as s` binds `s`.
                        let bound = text(local).map(|l| l.split('.').next().unwrap_or(l));
                        if let Some(l) = bound {
                            if is_django(module) || has_signals_segment(module) {
                                out.imported.insert(l.to_string());
                            }
                        }
                    }
                }
                "assignment" => {
                    let left = n
                        .child_by_field_name("left")
                        .and_then(|l| dotted(l, source));
                    let signal = n
                        .child_by_field_name("right")
                        .filter(|r| r.kind() == "call")
                        .and_then(|r| r.child_by_field_name("function"))
                        .and_then(|f| dotted(f, source))
                        .is_some_and(|f| topic_of(f) == "Signal");
                    if let (Some(left), true) = (left, signal) {
                        out.defined.insert(topic_of(left).to_string());
                    }
                }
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
        out
    }

    /// Whether the file imports from `django`: the gate of `@receiver`.
    pub(super) fn django(&self) -> bool {
        self.django
    }

    /// Whether the dotted name `object` (the receiver of a `connect` / `send`) names a signal: a
    /// Django built-in, one assigned `Signal(..)` in this file, or one reached through a name
    /// imported from `django`, from a `signals` module or as the module `signals`.
    fn is_signal(&self, object: &str) -> bool {
        let root = object.split('.').next().unwrap_or(object);
        self.django
            && (BUILTIN_SIGNALS.contains(&topic_of(object))
                || self.defined.contains(topic_of(object))
                || self.imported.contains(root))
    }
}

/// The text of a plain dotted name (`sig`, `signals.sig`), `None` for anything else (a call, a
/// subscript) or one rooted at `self` / `cls` (an instance attribute is no module-level signal).
fn dotted<'s>(n: Node, source: &'s [u8]) -> Option<&'s str> {
    let mut cur = n;
    while cur.kind() == "attribute" {
        cur = cur.child_by_field_name("object")?;
    }
    if cur.kind() != "identifier" {
        return None;
    }
    let text = n.utf8_text(source).ok()?;
    let root = cur.utf8_text(source).ok()?;
    (!matches!(root, "self" | "cls")).then_some(text)
}

/// The signal a name stands for: its last segment (`models.signals.post_save` is `post_save`).
fn topic_of(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// The arguments of `call`, comments left out.
fn arguments<'t>(call: Node<'t>) -> Vec<Node<'t>> {
    let Some(args) = call.child_by_field_name("arguments") else {
        return Vec::new();
    };
    let mut c = args.walk();
    let out = args
        .named_children(&mut c)
        .filter(|a| a.kind() != "comment")
        .collect();
    out
}

fn keyword<'s, 't>(arg: Node<'t>, source: &'s [u8]) -> Option<(&'s str, Node<'t>)> {
    if arg.kind() != "keyword_argument" {
        return None;
    }
    let name = arg.child_by_field_name("name")?.utf8_text(source).ok()?;
    Some((name, arg.child_by_field_name("value")?))
}

/// `(object text, method row)` of a `obj.method(..)` call whose method is one of `methods` and
/// whose object names a signal of this file.
fn method_call<'s>(
    call: Node,
    source: &'s [u8],
    signals: &Signals,
    methods: &[&str],
) -> Option<(&'s str, usize)> {
    let func = call
        .child_by_field_name("function")
        .filter(|f| f.kind() == "attribute")?;
    let method = func.child_by_field_name("attribute")?;
    methods
        .contains(&method.utf8_text(source).ok()?)
        .then_some(())?;
    let object = dotted(func.child_by_field_name("object")?, source)?;
    signals.is_signal(object).then_some(())?;
    Some((object, method.start_position().row + 1))
}

/// The topic of an `X.send(sender=..)` / `X.send_robust(sender=..)`. Its line is the one of the
/// method token, which the extractor reads for every producer call.
pub(super) fn send_call(call: Node, source: &[u8], signals: &Signals) -> Option<String> {
    let (object, _) = method_call(call, source, signals, &["send", "send_robust"])?;
    arguments(call)
        .into_iter()
        .any(|a| keyword(a, source).is_some_and(|(k, _)| k == "sender"))
        .then(|| topic_of(object).to_string())
}

/// One `X.connect(h, ..)`.
pub(super) struct Connect<'t> {
    pub topic: String,
    /// 1-based row of the `connect` token.
    pub line: usize,
    /// The receiver argument: a name, an attribute or a lambda (a string is no handler:
    /// `nats.connect("url")`).
    pub handler: Node<'t>,
}

pub(super) fn connect_call<'t>(
    call: Node<'t>,
    source: &[u8],
    signals: &Signals,
) -> Option<Connect<'t>> {
    let (object, line) = method_call(call, source, signals, &["connect"])?;
    let mut receiver = None;
    let mut positional = 0;
    for a in arguments(call) {
        match keyword(a, source) {
            Some(("receiver", v)) => receiver = Some(v),
            Some((k, _)) if CONNECT_KEYWORDS.contains(&k) => {}
            Some(_) => return None,
            None if a.kind() == "list_splat" || a.kind() == "dictionary_splat" => return None,
            None => {
                positional += 1;
                receiver = receiver.or(Some(a));
            }
        }
    }
    // Django's `connect(receiver, sender=None, weak=True, dispatch_uid=None)`: one positional
    // receiver at most, and an argument that names a callable.
    let receiver = receiver.filter(|_| positional <= 1)?;
    matches!(receiver.kind(), "identifier" | "attribute" | "lambda").then_some(())?;
    Some(Connect {
        topic: topic_of(object).to_string(),
        line,
        handler: receiver,
    })
}

/// One signal a `@receiver(..)` decorator listens to.
pub(super) struct Receiver {
    pub topic: String,
    /// `sender=` when it is a plain dotted name.
    pub sender: Option<String>,
}

/// The signals of a `@receiver(sig, sender=M)` / `@x.receiver([a, b])` decorator.
pub(super) fn receivers(dec: Node, source: &[u8]) -> Vec<Receiver> {
    let Some(call) = dec.named_child(0).filter(|c| c.kind() == "call") else {
        return Vec::new();
    };
    let Some(func) = call
        .child_by_field_name("function")
        .and_then(|f| dotted(f, source))
    else {
        return Vec::new();
    };
    if topic_of(func) != "receiver" {
        return Vec::new();
    }
    let args = arguments(call);
    let sender = args
        .iter()
        .find_map(|a| keyword(*a, source).filter(|(k, _)| *k == "sender"))
        .and_then(|(_, v)| dotted(v, source))
        .filter(|s| !mesh_core::member_consts::literal_is_credential(s))
        .map(str::to_string);
    let Some(first) = args.first().filter(|a| a.kind() != "keyword_argument") else {
        return Vec::new();
    };
    let mut signals = Vec::new();
    match first.kind() {
        "list" | "tuple" => {
            let mut c = first.walk();
            signals.extend(
                first
                    .named_children(&mut c)
                    .filter_map(|e| dotted(e, source)),
            );
        }
        _ => signals.extend(dotted(*first, source)),
    }
    signals
        .into_iter()
        .map(|s| Receiver {
            topic: topic_of(s).to_string(),
            sender: sender.clone(),
        })
        .collect()
}
