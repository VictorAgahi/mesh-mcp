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
