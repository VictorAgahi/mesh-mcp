//! `[[engines.calls.dispatch]]` rules, compiled (9.0 T93). The one parser of the three rule forms:
//! the calls layer derives edges from [`CompiledRule`]s and `doctor` validates with
//! [`check_dispatch_rule`], so the two cannot read a rule differently. Derivation is in
//! `calls/declared.rs`.
//!
//! Four forms: receiver, fan-out, table, and callee + argument (9.0 T95). The last is the precise
//! one: the target comes from a positional argument at each call site instead of every caller
//! reaching every target.

use crate::config::{DispatchRule, MAX_DISPATCH_RULES};
use crate::types::CompactStr;
use globset::{Glob, GlobMatcher};

/// Longest `reason` printed on a hop, in characters.
const MAX_REASON_CHARS: usize = 160;

#[derive(Debug, Clone)]
pub(in crate::contracts) enum Shape {
    /// `registry.m()` on a local or parameter reaches method `m` (or the fixed `method`) of `class`.
    Receiver {
        receiver: CompactStr,
        class: CompactStr,
        method: Option<CompactStr>,
    },
    /// Each `class.<method glob>` callable reaches the same-named method of every subclass of `base`.
    FanOut {
        class: CompactStr,
        method: GlobMatcher,
        base: CompactStr,
    },
    /// Each callable matching `caller` reaches every method of `class` matching `method`.
    Table {
        caller: GlobMatcher,
        class: CompactStr,
        method: GlobMatcher,
    },
    /// The caller of a call site whose callee matches `callee` reaches
    /// `class.<prefix><m><suffix>`, `m` read from positional argument `arg` (1-based).
    CalleeArg {
        callee: GlobMatcher,
        arg: usize,
        class: CompactStr,
        prefix: CompactStr,
        suffix: CompactStr,
    },
}

/// Most positional arguments an argument rule may look at (the extractor records that many).
pub const MAX_DISPATCH_ARG: usize = 16;

/// Longest argument text an extractor keeps; a longer one is recorded as unresolved.
pub const MAX_ARG_TEXT_BYTES: usize = 256;

#[derive(Debug, Clone)]
pub(in crate::contracts) struct CompiledRule {
    /// Position in the configured list (what `doctor` reports).
    pub(in crate::contracts) index: usize,
    pub(in crate::contracts) shape: Shape,
    /// Printed on every hop of the rule: one line, bounded.
    pub(in crate::contracts) reason: CompactStr,
}

/// A character a reason may not carry into an answer: the label brackets and markup that could
/// close `[declared: ...]` or forge another label, control characters (Cc, but whitespace is
/// collapsed afterwards) and the invisible format characters (Cf) that reorder or hide text.
// shortcut: Cf is the common ranges (soft hyphen, Arabic marks, zero-width, bidi, joiners,
// invisible operators, BOM, tags), not the whole table; add a general-category crate if one is wanted.
fn is_markup(c: char) -> bool {
    matches!(c, '[' | ']' | '`' | '<' | '>')
        || (c.is_control() && !c.is_whitespace())
        || matches!(
            c as u32,
            0xAD | 0x600..=0x605
                | 0x61C
                | 0x6DD
                | 0x70F
                | 0x8E2
                | 0x180E
                | 0x200B..=0x200F
                | 0x202A..=0x202E
                | 0x2060..=0x2064
                | 0x2066..=0x206F
                | 0xFEFF
                | 0xFFF9..=0xFFFB
                | 0xE0001
                | 0xE0020..=0xE007F
        )
}

/// `s` as one bounded line an answer can print: markup and invisible characters dropped,
/// whitespace collapsed, at most `max` characters. `None` when nothing is left (a blank text).
pub(in crate::contracts) fn one_line(s: &str, max: usize) -> Option<String> {
    let line = s
        .chars()
        .filter(|&c| !is_markup(c))
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    (!line.is_empty()).then(|| line.chars().take(max).collect())
}

pub(in crate::contracts) fn ident(s: &str) -> Result<CompactStr, String> {
    let ok = !s.is_empty() && s.chars().all(|c| c.is_alphanumeric() || c == '_');
    ok.then(|| CompactStr::new(s))
        .ok_or_else(|| format!("{s:?} is not a plain name"))
}

fn ident_or_empty(s: &str) -> Result<CompactStr, String> {
    if s.is_empty() {
        Ok(CompactStr::default())
    } else {
        ident(s)
    }
}

pub(in crate::contracts) fn glob(g: &str) -> Result<GlobMatcher, String> {
    if g.is_empty() {
        return Err("an empty glob".to_string());
    }
    Glob::new(g)
        .map(|g| g.compile_matcher())
        .map_err(|e| format!("glob {g:?}: {e}"))
}

/// `Class.rest` -> (`Class`, `rest`).
fn class_and<'a>(s: &'a str, what: &str) -> Result<(CompactStr, &'a str), String> {
    let (class, rest) = s
        .split_once('.')
        .ok_or_else(|| format!("`{what}` {s:?} must be `<Class>.<method>`"))?;
    Ok((ident(class)?, rest))
}

pub(in crate::contracts) fn compile(
    index: usize,
    rule: &DispatchRule,
) -> Result<CompiledRule, String> {
    let reason: CompactStr = one_line(&rule.reason, MAX_REASON_CHARS)
        .ok_or_else(|| "`reason` is required".to_string())?
        .into();
    let to = rule.to.trim();
    if let Some(callee) = rule.callee.as_deref().map(str::trim) {
        if rule.receiver.is_some() || rule.caller.is_some() {
            return Err("`callee` excludes `receiver` and `caller`".to_string());
        }
        let arg = rule
            .arg
            .filter(|a| (1..=MAX_DISPATCH_ARG).contains(a))
            .ok_or_else(|| {
                format!("`callee` needs `arg`, a position from 1 to {MAX_DISPATCH_ARG}")
            })?;
        let (class, method) = class_and(to, "to")?;
        let (prefix, suffix) = method
            .split_once("{arg}")
            .filter(|(_, s)| !s.contains("{arg}"))
            .ok_or_else(|| {
                "`to` must hold `{arg}` once, as `<Class>.<prefix>{arg}<suffix>`".to_string()
            })?;
        let shape = Shape::CalleeArg {
            callee: glob(callee)?,
            arg,
            class,
            prefix: ident_or_empty(prefix)?,
            suffix: ident_or_empty(suffix)?,
        };
        return Ok(CompiledRule {
            index,
            shape,
            reason,
        });
    }
    if rule.arg.is_some() {
        return Err("`arg` is only valid with `callee`".to_string());
    }
    if to.contains("{arg}") {
        return Err("`{arg}` in `to` is only valid with `callee` and `arg`".to_string());
    }
    let shape = match (
        rule.receiver.as_deref().map(str::trim),
        rule.caller.as_deref().map(str::trim),
    ) {
        (Some(receiver), None) => {
            let (class, method) = class_and(to, "to")?;
            Shape::Receiver {
                receiver: ident(receiver)?,
                class,
                method: (method != "{callee}").then(|| ident(method)).transpose()?,
            }
        }
        (None, Some(caller)) => match to.split_once("+.") {
            Some((base, "{caller}")) => {
                let (class, method) = class_and(caller, "caller")?;
                Shape::FanOut {
                    class,
                    method: glob(method)?,
                    base: ident(base)?,
                }
            }
            Some(_) => return Err("`to` of a fan-out must end in `+.{caller}`".to_string()),
            None => {
                let (class, method) = class_and(to, "to")?;
                Shape::Table {
                    caller: glob(caller)?,
                    class,
                    method: glob(method)?,
                }
            }
        },
        _ => return Err("exactly one of `receiver` or `caller` is required".to_string()),
    };
    Ok(CompiledRule {
        index,
        shape,
        reason,
    })
}

/// Why `rule` would be ignored, `Ok` when the engine reads it (`doctor`).
pub fn check_dispatch_rule(rule: &DispatchRule) -> Result<(), String> {
    compile(0, rule).map(|_| ())
}

/// The rules the engine reads: the first [`MAX_DISPATCH_RULES`], invalid ones skipped.
pub(in crate::contracts) fn compile_all(rules: &[DispatchRule]) -> Vec<CompiledRule> {
    rules
        .iter()
        .take(MAX_DISPATCH_RULES)
        .enumerate()
        .filter_map(|(i, r)| compile(i, r).ok())
        .collect()
}

/// The receiver names of the receiver-form rules, sorted: the only locals an extractor records.
pub fn dispatch_receivers(rules: &[DispatchRule]) -> Vec<String> {
    let mut names: Vec<String> = compile_all(rules)
        .into_iter()
        .filter_map(|r| match r.shape {
            Shape::Receiver { receiver, .. } => Some(receiver.to_string()),
            _ => None,
        })
        .collect();
    names.sort();
    names.dedup();
    names
}

/// The callee globs and argument positions of the argument-form rules, sorted: the only call sites
/// an extractor records an argument for (`ExtractConfig::call_arg_callees`, part of the parse
/// cache fingerprint). Empty without such a rule: extraction is unchanged.
pub fn dispatch_arg_callees(rules: &[DispatchRule]) -> Vec<(String, usize)> {
    let mut out: Vec<(String, usize)> = compile_all(rules)
        .into_iter()
        .filter_map(|r| match r.shape {
            Shape::CalleeArg { callee, arg, .. } => Some((callee.glob().glob().to_string(), arg)),
            _ => None,
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The argument positions an extractor records, per callee glob (built once per file from
/// [`dispatch_arg_callees`]).
#[derive(Debug, Clone, Default)]
pub struct ArgGate(Vec<(GlobMatcher, usize)>);

impl ArgGate {
    /// Globs that do not compile are dropped (they came from a compiled rule, so none should).
    pub fn new(callees: &[(String, usize)]) -> Self {
        Self(
            callees
                .iter()
                .filter_map(|(g, a)| glob(g).ok().map(|m| (m, *a)))
                .collect(),
        )
    }

    /// Whether any rule exists.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether some rule matches a call site of `callee`.
    pub fn matches(&self, callee: &str) -> bool {
        self.0.iter().any(|(m, _)| m.is_match(callee))
    }

    /// The positions (sorted, distinct) the rules matching `callee` read.
    pub fn positions(&self, callee: &str) -> Vec<usize> {
        let mut v: Vec<usize> = self
            .0
            .iter()
            .filter(|(m, _)| m.is_match(callee))
            .map(|&(_, a)| a)
            .collect();
        v.sort_unstable();
        v.dedup();
        v
    }
}

/// `text` as the method names it designates: each element of a dotted identifier `A.B.C` or of a
/// list / tuple literal of them (`[A.X, (B.Y)]`) gives its last segment lowercased; they come back
/// space-joined, in order, without repeats. `None` for anything else (a string literal, a call, a
/// bare variable, a nested expression): the argument is not read, never guessed.
pub fn arg_method_names(text: &str) -> Option<String> {
    let t = text.trim();
    if t.len() > MAX_ARG_TEXT_BYTES {
        return None;
    }
    let inner = [("[", "]"), ("(", ")")]
        .iter()
        .find_map(|(o, c)| t.strip_prefix(o)?.strip_suffix(c))
        .unwrap_or(t);
    let items: Vec<&str> = inner.split(',').map(str::trim).collect();
    // A trailing comma leaves one empty element; any other empty element is a malformed list.
    let items = match items.split_last() {
        Some((&"", rest)) if !rest.is_empty() => rest,
        _ => &items[..],
    };
    let mut out: Vec<String> = Vec::new();
    for item in items {
        let item = item
            .strip_prefix('(')
            .and_then(|i| i.strip_suffix(')'))
            .map_or(*item, str::trim);
        let mut segs = item.split('.').map(str::trim);
        let last = segs.next_back()?;
        let head: Vec<&str> = segs.collect();
        let word = |s: &str| {
            s.chars()
                .next()
                .is_some_and(|c| c.is_alphabetic() || c == '_' || c == '$')
                && s.chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == '$')
        };
        if head.is_empty() || !head.iter().all(|s| word(s)) || !word(last) {
            return None;
        }
        let m = last.to_lowercase();
        if !out.contains(&m) {
            out.push(m);
        }
    }
    (!out.is_empty()).then(|| out.join(" "))
}
