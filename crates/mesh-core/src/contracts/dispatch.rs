//! `[[engines.calls.dispatch]]` rules, compiled (9.0 T93). The one parser of the three rule forms:
//! the calls layer derives edges from [`CompiledRule`]s and `doctor` validates with
//! [`check_dispatch_rule`], so the two cannot read a rule differently. Derivation is in
//! `calls/declared.rs`.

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
}

#[derive(Debug, Clone)]
pub(in crate::contracts) struct CompiledRule {
    /// Position in the configured list (what `doctor` reports).
    pub(in crate::contracts) index: usize,
    pub(in crate::contracts) shape: Shape,
    /// Printed on every hop of the rule: one line, bounded.
    pub(in crate::contracts) reason: CompactStr,
}

fn ident(s: &str) -> Result<CompactStr, String> {
    let ok = !s.is_empty() && s.chars().all(|c| c.is_alphanumeric() || c == '_');
    ok.then(|| CompactStr::new(s))
        .ok_or_else(|| format!("{s:?} is not a plain name"))
}

fn glob(g: &str) -> Result<GlobMatcher, String> {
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
    let reason = rule.reason.split_whitespace().collect::<Vec<_>>().join(" ");
    if reason.is_empty() {
        return Err("`reason` is required".to_string());
    }
    let reason: CompactStr = reason
        .chars()
        .take(MAX_REASON_CHARS)
        .collect::<String>()
        .into();
    let to = rule.to.trim();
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
