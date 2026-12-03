//! `[[engines.calls.mark]]` rules, compiled (9.0 T94). The one parser of a rule: the calls layer
//! derives its entry and sink callables from [`CompiledMark`]s and `doctor` validates with
//! [`check_mark_rule`], so the two cannot read a rule differently. Matching is in
//! `calls/marks.rs`.

use super::dispatch::{glob, ident, one_line};
use crate::config::{file_pattern_error, split_top_level, MarkRole, MarkRule, MAX_MARK_RULES};
use crate::types::CompactStr;
use globset::{GlobBuilder, GlobMatcher};
use serde::Serialize;

/// Longest `label` printed on a step, in characters.
const MAX_LABEL_CHARS: usize = 32;
/// Longest `reason` kept, in characters.
const MAX_REASON_CHARS: usize = 160;

/// What a marked callable is called in answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::contracts) enum Display {
    /// `{owner}`: the class name.
    Owner,
    /// `{owner}.{method}`: the default name of a method.
    OwnerMethod,
}

#[derive(Debug, Clone)]
pub(in crate::contracts) struct CompiledMark {
    /// Position in the configured list (what `doctor` reports).
    pub(in crate::contracts) index: usize,
    pub(in crate::contracts) role: MarkRole,
    pub(in crate::contracts) label: CompactStr,
    pub(in crate::contracts) extends: Option<CompactStr>,
    pub(in crate::contracts) method: Option<GlobMatcher>,
    /// Alternatives of the `path` selector; the file matches when any does.
    pub(in crate::contracts) path: Option<Vec<GlobMatcher>>,
    pub(in crate::contracts) name: Option<GlobMatcher>,
    /// Whether `name` holds a dot, which makes it match `Owner.name`.
    pub(in crate::contracts) name_qualified: bool,
    pub(in crate::contracts) display: Option<Display>,
}

/// What a step carries once a callable is marked: printed as `[declared <role>: <label>]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CallMark {
    pub role: MarkRole,
    pub label: CompactStr,
}

impl CallMark {
    /// `declared entry: action`.
    pub fn text(&self) -> String {
        let role = match self.role {
            MarkRole::Entry => "entry",
            MarkRole::Sink => "sink",
        };
        format!("declared {role}: {}", self.label)
    }
}

fn trimmed(s: &Option<String>) -> Option<&str> {
    s.as_deref().map(str::trim)
}

/// A file glob over the ROOT-RELATIVE path: relative globs match at any directory depth
/// (`jobs/steps/**` selects `app/jobs/steps/a.ts`), `*` stays within one directory and only
/// `**` crosses them, comma lists and one level of braces as `file_pattern` reads them.
fn path_globs(p: &str) -> Result<Vec<GlobMatcher>, String> {
    if let Some(why) = file_pattern_error(p) {
        return Err(format!("`path` {p:?}: {why}"));
    }
    let mut out = Vec::new();
    for alt in split_top_level(p).into_iter().map(str::trim) {
        if alt.is_empty() {
            return Err(format!("`path` {p:?} has an empty alternative"));
        }
        let anchored = alt.starts_with('/') || alt.starts_with("**");
        let g = if anchored {
            alt.to_string()
        } else {
            format!("**/{alt}")
        };
        out.push(
            GlobBuilder::new(&g)
                .literal_separator(true)
                .build()
                .map_err(|e| format!("`path` {alt:?}: {e}"))?
                .compile_matcher(),
        );
    }
    Ok(out)
}

pub(in crate::contracts) fn compile(index: usize, rule: &MarkRule) -> Result<CompiledMark, String> {
    let label = one_line(&rule.label, MAX_LABEL_CHARS)
        .ok_or_else(|| "`label` is required".to_string())?
        .into();
    one_line(&rule.reason, MAX_REASON_CHARS).ok_or_else(|| "`reason` is required".to_string())?;
    let (extends, method, path, name) = (
        trimmed(&rule.extends),
        trimmed(&rule.method),
        trimmed(&rule.path),
        trimmed(&rule.name),
    );
    if extends.is_none() && method.is_none() && path.is_none() && name.is_none() {
        return Err("at least one of `extends`, `method`, `path`, `name` is required".to_string());
    }
    let display = match trimmed(&rule.display) {
        None => None,
        Some("{owner}") => Some(Display::Owner),
        Some("{owner}.{method}") => Some(Display::OwnerMethod),
        Some(d) => {
            return Err(format!(
                "`display` {d:?} must be `{{owner}}` or `{{owner}}.{{method}}`"
            ))
        }
    };
    Ok(CompiledMark {
        index,
        role: rule.role,
        label,
        extends: extends.map(ident).transpose()?,
        method: method.map(glob).transpose()?,
        path: path.map(path_globs).transpose()?,
        name: name.map(glob).transpose()?,
        name_qualified: name.is_some_and(|n| n.contains('.')),
        display,
    })
}

/// Why `rule` would be ignored, `Ok` when the engine reads it (`doctor`).
pub fn check_mark_rule(rule: &MarkRule) -> Result<(), String> {
    compile(0, rule).map(|_| ())
}

/// The rules the engine reads: the first [`MAX_MARK_RULES`], invalid ones skipped.
pub(in crate::contracts) fn compile_all(rules: &[MarkRule]) -> Vec<CompiledMark> {
    rules
        .iter()
        .take(MAX_MARK_RULES)
        .enumerate()
        .filter_map(|(i, r)| compile(i, r).ok())
        .collect()
}
