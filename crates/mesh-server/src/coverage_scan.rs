//! The broker-agnostic scan behind `mesh-mcp coverage` and the "message-like calls the graph did
//! not bind" section of `analyze_impact` and `trace_flow`: publish / consume-like call sites found
//! in the source, paired one to one with the producer and consumer sites the event graph holds.

use crate::indexer::WorkspaceIndexer;
use mesh_core::config::{Config, CoverageIgnore};
use mesh_core::config_values::mask_placeholder_defaults;
use mesh_core::member_consts::name_is_printable;
use mesh_core::{
    is_generated_path, is_test_path, AppState, ContractGraph, EdgeConfidence, EdgeKind,
    MeshSnapshot,
};
use mesh_parsers::AstGuard;
use rayon::prelude::*;
use regex::Regex;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

/// A candidate and a graph site are the same site when they are in the same file and at most
/// this many lines apart (a call can span lines; a decorator sits above its method).
pub(crate) const LINE_WINDOW: usize = 3;
/// Longest candidate text printed, in characters.
pub(crate) const TEXT_CHARS: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lang {
    JsTs,
    Python,
    CSharp,
    Go,
    Rust,
    Java,
}

impl Lang {
    pub(crate) fn of(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        Some(match ext.as_str() {
            "js" | "jsx" | "mjs" | "cjs" | "ts" | "tsx" | "mts" | "cts" => Self::JsTs,
            "py" => Self::Python,
            "cs" => Self::CSharp,
            "go" => Self::Go,
            "rs" => Self::Rust,
            "java" => Self::Java,
            _ => return None,
        })
    }
}

/// One generic idiom. `langs` empty means every language. No library names: a row says how
/// code usually talks to a broker, and the agent finds the library by reading the unbound list.
pub(crate) struct Row {
    pattern: &'static str,
    langs: &'static [Lang],
}

/// The whole candidate table. Matching runs on source with comments blanked and string
/// contents blanked (quotes kept), so `// publish(` and `"emit("` never match.
pub(crate) const ROWS: &[Row] = &[
    // a method whose name is or ends with a message verb: bus.publish(, client.sendAsync(
    Row {
        pattern: r"(?i)(?:\?\.|\.|::|->)\s*\w*(?:publish|emit|send|produce|dispatch|enqueue|subscribe|consume)(?:async)?\s*\(",
        langs: &[],
    },
    // a job queue call by exact name: task.delay(, fn.apply_async(, queue.addJob(
    Row {
        pattern: r"(?i)(?:\?\.|\.|::|->)\s*(?:delay|apply_async|add_?job)\s*\(",
        langs: &[],
    },
    // emitter style registration with a string literal event name: socket.on('x',
    Row {
        pattern: r#"(?:\?\.|\.)\s*on\s*\(\s*[rbfu]{0,2}["'`]"#,
        langs: &[],
    },
    // listen / process with a string literal channel (a numeric port is not a channel)
    Row {
        pattern: r#"(?i)(?:\?\.|\.|::|->)\s*(?:listen|process)\s*\(\s*[rbfu]{0,2}["'`]"#,
        langs: &[],
    },
    // a decorator whose name says listener, subscriber, consumer, handler, processor or pattern
    Row {
        pattern: r"(?i)@[\w.]*(?:listener|subscribe|consumer|handler|eventpattern|messagepattern|processor|process)\w*",
        langs: &[Lang::JsTs, Lang::Python, Lang::Java],
    },
    // a C# attribute with such a name: [KafkaListener], [EventHandler]
    Row {
        pattern: r"(?i)\[\s*(?:\w+\.)*\w*(?:listener|subscribe|consumer|handler|eventpattern|messagepattern|processor)\w*\s*[\](]",
        langs: &[Lang::CSharp],
    },
    // a C# class implementing a consumer or handler interface: IConsumer<T>. MediatR's
    // IRequestHandler<T> is a real in-process handler and stays; IExceptionHandler<T> is
    // dropped by NOISE_WORDS.
    Row {
        pattern: r"\bI\w*(?:Consumer|Handler)\s*<",
        langs: &[Lang::CSharp],
    },
];

/// A receiver that is an HTTP response, not a message sender: `res.send(`. One list, matched
/// on the identifier before the dot.
pub(crate) const NOISE_RECEIVERS: &[&str] = &["res", "resp", "response", "reply", "rep"];

/// Words that make an otherwise matching decorator, attribute or interface an error handler,
/// not a message handler.
pub(crate) const NOISE_WORDS: &[&str] = &["exception", "error"];

pub(crate) static COMPILED: LazyLock<Vec<(&'static Row, Regex)>> = LazyLock::new(|| {
    ROWS.iter()
        // The table is constant and covered by a test: a bad pattern would fail it.
        .filter_map(|row| Regex::new(row.pattern).ok().map(|re| (row, re)))
        .collect()
});

/// Blanks comments and string contents (quotes and newlines kept), same length as `src`, so
/// offsets and line numbers still point into the original.
///
/// shortcut: no nested JS template `${}` and no JS regex literals, so a stray quote in a regex
/// can blank the rest of its line; upgrade if the unbound list shows it.
pub(crate) fn mask(src: &[u8], lang: Lang) -> Vec<u8> {
    let mut out = src.to_vec();
    let n = src.len();
    let hash_comment = lang == Lang::Python;
    let single_quote_string = matches!(lang, Lang::JsTs | Lang::Python);
    let triple = matches!(lang, Lang::Python | Lang::Java | Lang::CSharp);
    let backtick = matches!(lang, Lang::JsTs | Lang::Go);
    let blank = |out: &mut Vec<u8>, from: usize, to: usize| {
        for b in &mut out[from..to.min(n)] {
            if *b != b'\n' {
                *b = b' ';
            }
        }
    };
    let mut i = 0;
    while i < n {
        let c = src[i];
        if (hash_comment && c == b'#') || (!hash_comment && src[i..].starts_with(b"//")) {
            let end = src[i..]
                .iter()
                .position(|&b| b == b'\n')
                .map_or(n, |p| i + p);
            blank(&mut out, i, end);
            i = end;
        } else if !hash_comment && src[i..].starts_with(b"/*") {
            let end = find(src, i + 2, b"*/").map_or(n, |p| p + 2);
            blank(&mut out, i, end);
            i = end;
        } else if triple
            && (src[i..].starts_with(b"\"\"\"")
                || (lang == Lang::Python && src[i..].starts_with(b"'''")))
        {
            let (close, after) = find(src, i + 3, &src[i..i + 3]).map_or((n, n), |p| (p, p + 3));
            blank(&mut out, i + 3, close);
            i = after;
        } else if lang == Lang::Rust && c == b'r' && is_raw_rust_string(src, i) {
            let hashes = src[i + 1..].iter().take_while(|&&b| b == b'#').count();
            let mut close = vec![b'"'];
            close.extend(std::iter::repeat_n(b'#', hashes));
            let body = i + 2 + hashes;
            let (end, after) = find(src, body, &close).map_or((n, n), |p| (p, p + close.len()));
            blank(&mut out, body, end);
            i = after;
        } else if lang == Lang::CSharp && src[i..].starts_with(b"@\"") {
            let mut j = i + 2;
            while j < n {
                if src[j] == b'"' {
                    if src.get(j + 1) == Some(&b'"') {
                        j += 2;
                        continue;
                    }
                    break;
                }
                j += 1;
            }
            blank(&mut out, i + 2, j);
            i = (j + 1).min(n);
        } else if c == b'"' || (c == b'\'' && single_quote_string) || (c == b'`' && backtick) {
            let escapes = !(c == b'`' && lang == Lang::Go);
            let multiline = c == b'`';
            let mut j = i + 1;
            while j < n && src[j] != c {
                if escapes && src[j] == b'\\' {
                    j += 1;
                } else if src[j] == b'\n' && !multiline {
                    break;
                }
                j += 1;
            }
            blank(&mut out, i + 1, j.min(n));
            i = (j + 1).min(n);
        } else if c == b'\'' {
            // A char literal in the C family, or a Rust lifetime (not a literal at all).
            i += char_literal_len(&src[i..]).unwrap_or(1);
        } else {
            i += 1;
        }
    }
    out
}

pub(crate) fn find(src: &[u8], from: usize, needle: &[u8]) -> Option<usize> {
    src.get(from..)?
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|p| from + p)
}

/// `r"`, `r#"`, `r##"` at `i`, with `r` not the tail of an identifier.
pub(crate) fn is_raw_rust_string(src: &[u8], i: usize) -> bool {
    let prev_ident = i > 0 && (src[i - 1].is_ascii_alphanumeric() || src[i - 1] == b'_');
    if prev_ident && src[i - 1] != b'b' {
        return false;
    }
    let hashes = src[i + 1..].iter().take_while(|&&b| b == b'#').count();
    src.get(i + 1 + hashes) == Some(&b'"')
}

/// Byte length of a char literal (`'a'`, `'\n'`, `'é'`) at the start of `s`, else `None`.
pub(crate) fn char_literal_len(s: &[u8]) -> Option<usize> {
    let rest = s.get(1..)?;
    if rest.first() == Some(&b'\\') {
        let close = rest.iter().take(12).skip(2).position(|&b| b == b'\'')?;
        return Some(close + 4);
    }
    let width = match *rest.first()? {
        b if b < 0x80 => 1,
        b if b >> 5 == 0b110 => 2,
        b if b >> 4 == 0b1110 => 3,
        _ => 4,
    };
    (rest.get(width) == Some(&b'\'')).then_some(width + 2)
}

/// A publish / consume-like site found in the source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Candidate {
    /// Index of the root in the workspace's root list.
    pub(crate) root: usize,
    /// Path as printed (relative to the config directory when under it, `/` separators).
    pub(crate) path: String,
    /// Absolute path, to compare with the graph's file paths.
    pub(crate) file: PathBuf,
    pub(crate) line: usize,
    pub(crate) text: String,
}

/// Candidate lines of one file: line number to its trimmed text.
pub(crate) fn scan_source(src: &[u8], lang: Lang) -> BTreeMap<usize, String> {
    let masked_bytes = mask(src, lang);
    let masked = String::from_utf8_lossy(&masked_bytes);
    let mut starts = vec![0usize];
    starts.extend(masked.match_indices('\n').map(|(i, _)| i + 1));
    let original = String::from_utf8_lossy(src);
    let lines: Vec<&str> = original.split('\n').collect();
    let mut out = BTreeMap::new();
    for (row, re) in COMPILED.iter() {
        if !row.langs.is_empty() && !row.langs.contains(&lang) {
            continue;
        }
        for caps in re.captures_iter(&masked) {
            let Some(m) = caps.get(0) else { continue };
            // Every row with a language list names a handler: an error handler is not one.
            let lower = m.as_str().to_ascii_lowercase();
            if !row.langs.is_empty() && NOISE_WORDS.iter().any(|w| lower.contains(w)) {
                continue;
            }
            if receiver_before(&masked, m.start())
                .is_some_and(|r| NOISE_RECEIVERS.iter().any(|n| n.eq_ignore_ascii_case(r)))
            {
                continue;
            }
            let line = starts.partition_point(|&s| s <= m.start());
            let shown = lines.get(line - 1).map_or("", |l| l.trim());
            out.entry(line).or_insert_with(|| clip(shown));
        }
    }
    out
}

/// The identifier right before the `.` / `::` / `->` that starts a call match at `at`.
pub(crate) fn receiver_before(masked: &str, at: usize) -> Option<&str> {
    let head = masked.get(..at)?.trim_end();
    let start = head
        .char_indices()
        .rev()
        .find(|(_, c)| !(c.is_alphanumeric() || *c == '_'))
        .map_or(0, |(p, c)| p + c.len_utf8());
    (start < head.len()).then(|| &head[start..])
}

pub(crate) fn clip(line: &str) -> String {
    let mut chars = line.chars();
    let head: String = chars.by_ref().take(TEXT_CHARS).collect();
    if chars.next().is_some() {
        format!("{head}...")
    } else {
        head
    }
}

/// `path` as the agent will open it: relative to `base` with `/` separators when under it.
pub(crate) fn display_path(base: &Path, path: &Path) -> String {
    let shown = path.strip_prefix(base).unwrap_or(path);
    let text = shown.to_string_lossy().replace('\\', "/");
    if text.is_empty() {
        ".".to_string()
    } else {
        text
    }
}

#[derive(Debug, Default)]
pub(crate) struct ScanTally {
    pub(crate) test_files: usize,
    pub(crate) generated_files: usize,
    /// Over the indexer's size, line-length or binary caps: the graph cannot hold them either.
    pub(crate) not_scanned: usize,
}

pub(crate) enum Scanned {
    Other,
    Test,
    Generated,
    Capped,
    Found(Vec<Candidate>),
}

pub(crate) fn scan_one(
    repo: mesh_core::types::RepoId,
    file: &Path,
    root: &Path,
    base: &Path,
) -> Scanned {
    let Some(lang) = Lang::of(file) else {
        return Scanned::Other;
    };
    let rel = file.strip_prefix(root).unwrap_or(file);
    if is_generated_path(rel) {
        return Scanned::Generated;
    }
    if is_test_path(rel) {
        return Scanned::Test;
    }
    // The size is read from the metadata first: a file over the cap is never loaded.
    match std::fs::metadata(file) {
        Ok(meta) if meta.len() <= AstGuard::MAX_FILE_SIZE_BYTES => {}
        _ => return Scanned::Capped,
    }
    let Ok(src) = std::fs::read(file) else {
        return Scanned::Capped;
    };
    let sniff = &src[..src.len().min(AstGuard::BINARY_SNIFF_LEN)];
    let long_line = src
        .split(|&b| b == b'\n')
        .any(|l| l.len() > AstGuard::MAX_LINE_LEN_BYTES);
    if sniff.contains(&0) || long_line {
        return Scanned::Capped;
    }
    let path = display_path(base, file);
    Scanned::Found(
        scan_source(&src, lang)
            .into_iter()
            .map(|(line, text)| Candidate {
                root: repo as usize,
                path: path.clone(),
                file: file.to_path_buf(),
                line,
                text,
            })
            .collect(),
    )
}

pub(crate) fn scan_files(
    files: &[(mesh_core::types::RepoId, PathBuf)],
    roots: &[PathBuf],
    base: &Path,
) -> (Vec<Candidate>, ScanTally) {
    let results: Vec<Scanned> = files
        .par_iter()
        .filter_map(|(repo, file)| {
            let root = roots.get(*repo as usize)?;
            Some(scan_one(*repo, file, root, base))
        })
        .collect();
    let mut tally = ScanTally::default();
    let mut out = Vec::new();
    for r in results {
        match r {
            Scanned::Other => {}
            Scanned::Test => tally.test_files += 1,
            Scanned::Generated => tally.generated_files += 1,
            Scanned::Capped => tally.not_scanned += 1,
            Scanned::Found(found) => out.extend(found),
        }
    }
    out.sort_by(|a, b| (&a.path, a.line).cmp(&(&b.path, b.line)));
    (out, tally)
}

/// A producer or consumer site the graph holds.
#[derive(Debug, Clone)]
pub(crate) struct GraphSite {
    pub(crate) file: PathBuf,
    pub(crate) line: usize,
    /// Every edge of the site is `exact`; a `heuristic` one makes the site heuristic.
    pub(crate) exact: bool,
    /// The topic keys of its edges (raw: printed only through [`printable_topic`]).
    pub(crate) topics: BTreeSet<String>,
}

/// The producer and consumer sites the graph holds: the node on the site end of every
/// `Produces` / `Consumes` edge, one per `(file, line)`.
pub(crate) fn graph_sites(graph: &mesh_core::ContractGraph) -> Vec<GraphSite> {
    let mut sites: BTreeMap<(PathBuf, usize), GraphSite> = BTreeMap::new();
    for e in graph.all_edges() {
        let id = match e.kind {
            EdgeKind::Produces => e.from,
            EdgeKind::Consumes => e.to,
            _ => continue,
        };
        let Some(node) = graph.get_node(id) else {
            continue;
        };
        let file = node.file_path.to_path_buf();
        let site = sites
            .entry((file.clone(), node.line_start))
            .or_insert_with(|| GraphSite {
                file,
                line: node.line_start,
                exact: true,
                topics: BTreeSet::new(),
            });
        site.exact &= e.confidence == EdgeConfidence::Exact;
        if let Some(topic) = &e.metadata {
            site.topics.insert(topic.to_string());
        }
    }
    sites.into_values().collect()
}

/// One graph site binds at most one candidate and a candidate at most one site: the pairs
/// within [`LINE_WINDOW`] are taken nearest first (ties: the earlier candidate line, then the
/// earlier site line). Returns, per candidate, the site it binds.
pub(crate) fn match_sites(candidates: &[Candidate], sites: &[GraphSite]) -> Vec<Option<usize>> {
    let mut by_file: HashMap<&Path, Vec<usize>> = HashMap::new();
    for (i, s) in sites.iter().enumerate() {
        by_file.entry(s.file.as_path()).or_default().push(i);
    }
    let mut pairs: Vec<(usize, usize, usize, usize, usize)> = Vec::new();
    for (ci, c) in candidates.iter().enumerate() {
        for &si in by_file.get(c.file.as_path()).into_iter().flatten() {
            let diff = sites[si].line.abs_diff(c.line);
            if diff <= LINE_WINDOW {
                pairs.push((diff, c.line, sites[si].line, ci, si));
            }
        }
    }
    pairs.sort_unstable();
    let mut bound: Vec<Option<usize>> = vec![None; candidates.len()];
    let mut taken = vec![false; sites.len()];
    for (_, _, _, ci, si) in pairs {
        if bound[ci].is_none() && !taken[si] {
            bound[ci] = Some(si);
            taken[si] = true;
        }
    }
    bound
}

#[derive(Debug, Serialize)]
pub(crate) struct IgnoredOut {
    pub(crate) path: String,
    pub(crate) line: usize,
    pub(crate) reason: String,
    /// Why the entry took no effect (no candidate at `path:line`, or its text changed): the
    /// candidate stays counted.
    pub(crate) stale: Option<String>,
}

/// Which candidate each `[[coverage.ignore]]` entry takes out, and why an entry did nothing.
pub(crate) fn resolve_ignores(
    candidates: &[Candidate],
    ignores: &[CoverageIgnore],
) -> (Vec<bool>, Vec<IgnoredOut>) {
    let mut ignored = vec![false; candidates.len()];
    let mut out = Vec::new();
    for i in ignores {
        let path = i.path.replace('\\', "/");
        let at = candidates
            .iter()
            .position(|c| c.path == path && c.line == i.line);
        let stale = match at {
            None => Some("no candidate at this path:line".to_string()),
            Some(ci) => match &i.text {
                Some(t) if clip(t.trim()) != candidates[ci].text => Some(format!(
                    "the line is now `{}`: not the text this entry was written for",
                    candidates[ci].text
                )),
                _ => {
                    ignored[ci] = true;
                    None
                }
            },
        };
        out.push(IgnoredOut {
            path,
            line: i.line,
            reason: i.reason.clone(),
            stale,
        });
    }
    out.sort_by(|a, b| (&a.path, a.line).cmp(&(&b.path, b.line)));
    (ignored, out)
}
pub(crate) fn ratio(part: usize, whole: usize) -> Option<f64> {
    (whole > 0).then(|| part as f64 / whole as f64)
}

pub(crate) fn percent(c: Option<f64>) -> String {
    c.map_or_else(|| "n/a".to_string(), |c| format!("{:.1} %", c * 100.0))
}

/// Every candidate of the workspace and whether the graph binds it. Raw: `[[coverage.ignore]]`
/// is applied when an answer is rendered, not here.
#[derive(Debug, Default)]
pub struct WorkspaceScan {
    pub(crate) candidates: Vec<Candidate>,
    pub(crate) bound: Vec<bool>,
}

/// The directory candidate paths print relative to: `workspace_root` when it resolved, else
/// the deepest directory holding every root (the config directory in the standard layout).
fn display_base(config: &Config, roots: &[PathBuf]) -> PathBuf {
    if let Some(base) = &config.workspace.resolved_workspace_root {
        return base.clone();
    }
    let Some((first, rest)) = roots.split_first() else {
        return PathBuf::new();
    };
    let mut base = first.clone();
    for r in rest {
        while !r.starts_with(&base) && base.pop() {}
    }
    base
}

/// Scans the crawled files of `roots` for message-like calls and pairs them with the sites of
/// `graph`. The one entry point of the scan: the tools reach it through [`cached_scan`].
pub fn scan_workspace(config: &Config, roots: &[PathBuf], graph: &ContractGraph) -> WorkspaceScan {
    let (files, _crawl) = WorkspaceIndexer::crawl_all_counted(config, roots);
    let base = display_base(config, roots);
    let (candidates, _tally) = scan_files(&files, roots, &base);
    let bound = match_sites(&candidates, &graph_sites(graph))
        .iter()
        .map(Option::is_some)
        .collect();
    WorkspaceScan { candidates, bound }
}

/// The scan of `snapshot`, computed by the first event query after an (re)index and kept until
/// the next snapshot generation: indexing itself never runs it.
pub fn cached_scan(state: &AppState, snapshot: &MeshSnapshot) -> Arc<WorkspaceScan> {
    state.derived.get_or_compute(snapshot.generation, || {
        let started = std::time::Instant::now();
        let scan = scan_workspace(
            &state.config,
            &state.allowed_roots,
            &snapshot.contract_graph,
        );
        tracing::info!(
            target: "mesh::coverage",
            "unbound message-like call scan: {} candidates in {:?}",
            scan.candidates.len(),
            started.elapsed()
        );
        scan
    })
}

/// Workspace coverage from which an answer lists nothing unless its own files hold unbound calls.
const QUIET_COVERAGE: f64 = 0.90;
/// Most unbound calls an answer lists.
const LISTED_MAX: usize = 10;
/// Shortest queried name (separators removed) that selects unbound calls by name.
const NAME_MIN_CHARS: usize = 3;

/// Lowercase with the separators of an event name removed, so `invoice.paid`, `invoice_paid` and
/// `publishInvoicePaid` meet.
fn squash(text: &str) -> String {
    text.chars()
        .filter(|c| !matches!(c, '_' | '-' | '.' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

/// A source line as an answer may print it: placeholder defaults masked, and every word of it
/// that is not a name (a token, a credential-shaped value) replaced.
fn printable_text(text: &str) -> String {
    let masked = mask_placeholder_defaults(text);
    let word = |c: char| c.is_ascii_alphanumeric() || "_-.:/=?&+%@".contains(c);
    let mut out = String::with_capacity(masked.len());
    let mut rest: &str = &masked;
    while !rest.is_empty() {
        let end = rest
            .find(|c: char| word(c) != word(rest.chars().next().unwrap_or(' ')))
            .unwrap_or(rest.len());
        let (piece, tail) = rest.split_at(end);
        let is_word = piece.chars().next().is_some_and(word);
        if is_word && !name_is_printable(piece) {
            out.push_str("[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]");
        } else {
            out.push_str(piece);
        }
        rest = tail;
    }
    out
}

/// The "message-like calls the graph did not bind" section of an event answer, or `None` when
/// the workspace has nothing unbound to say. `files` are the files the answer shows, in answer
/// order; with none (a zero-result answer) the unbound calls whose text holds `name` are listed
/// instead. At most `max_bytes` long, whatever the number of candidates.
pub(crate) fn unbound_section(
    scan: &WorkspaceScan,
    ignores: &[CoverageIgnore],
    files: &[PathBuf],
    name: &str,
    max_bytes: usize,
) -> Option<String> {
    let (ignored, _) = resolve_ignores(&scan.candidates, ignores);
    let counted: Vec<usize> = (0..scan.candidates.len())
        .filter(|&i| !ignored[i])
        .collect();
    let unbound: Vec<usize> = counted
        .iter()
        .copied()
        .filter(|&i| !scan.bound[i])
        .collect();
    if unbound.is_empty() {
        return None;
    }
    let total = unbound.len();
    let coverage = ratio(counted.len() - total, counted.len())?;
    let pct = percent(Some(coverage));
    let totals_line =
        format!("\n*coverage {pct}: {total} unbound message-like calls in the workspace*\n");

    let (mut listed, in_answer): (Vec<usize>, usize) = if files.is_empty() {
        let wanted = squash(name);
        let hits = if wanted.chars().count() < NAME_MIN_CHARS {
            Vec::new()
        } else {
            unbound
                .iter()
                .copied()
                .filter(|&i| squash(&scan.candidates[i].text).contains(&wanted))
                .collect()
        };
        (hits, 0)
    } else {
        let order: HashMap<&Path, usize> = files
            .iter()
            .enumerate()
            .rev()
            .map(|(i, f)| (f.as_path(), i))
            .collect();
        let mut hits: Vec<usize> = unbound
            .iter()
            .copied()
            .filter(|&i| order.contains_key(scan.candidates[i].file.as_path()))
            .collect();
        hits.sort_by_key(|&i| {
            let c = &scan.candidates[i];
            (order[c.file.as_path()], c.line)
        });
        let n = hits.len();
        (hits, n)
    };
    // A well covered workspace says so in one line; only the answer's own files get a list.
    if listed.is_empty() || (coverage >= QUIET_COVERAGE && files.is_empty()) {
        return Some(totals_line);
    }
    let by_name = listed.len();
    listed.truncate(LISTED_MAX);
    let mut header = format!(
        "\nMessage-like calls the graph did not bind ({in_answer} in the files of this answer, {total} in the workspace; coverage {pct}"
    );
    if files.is_empty() {
        header.push_str(&format!("; {by_name} match the queried name"));
    }
    header.push_str("):\n");
    const CLOSING: &str = "These may publish or consume events this answer does not show: read them, or grep the event name.\n";
    let mut out = header;
    let room = max_bytes.saturating_sub(CLOSING.len());
    let mut shown = 0;
    for &i in &listed {
        let c = &scan.candidates[i];
        let line = format!("- {}:{}  {}\n", c.path, c.line, printable_text(&c.text));
        if out.len() + line.len() > room {
            break;
        }
        out.push_str(&line);
        shown += 1;
    }
    if shown == 0 {
        return Some(totals_line);
    }
    out.push_str(CLOSING);
    Some(out)
}

/// [`unbound_section`] over the cached scan of `snapshot` and the config's `[[coverage.ignore]]`.
pub(crate) fn unbound_section_for(
    state: &AppState,
    snapshot: &MeshSnapshot,
    files: &[PathBuf],
    name: &str,
    max_bytes: usize,
) -> Option<String> {
    let scan = cached_scan(state, snapshot);
    unbound_section(&scan, &state.config.coverage.ignore, files, name, max_bytes)
}

#[cfg(test)]
mod section_tests {
    use super::*;

    fn scan_of(n: usize, text: &str) -> WorkspaceScan {
        let candidates = (0..n)
            .map(|i| Candidate {
                root: 0,
                path: "svc/a.ts".to_string(),
                file: PathBuf::from("/w/svc/a.ts"),
                line: i + 1,
                text: text.to_string(),
            })
            .collect();
        WorkspaceScan {
            candidates,
            bound: vec![false; n],
        }
    }

    #[test]
    fn at_most_ten_lines_and_never_more_than_the_byte_budget() {
        let scan = scan_of(300, &format!("bus.publish({})", "x".repeat(60)));
        let files = [PathBuf::from("/w/svc/a.ts")];
        let full = unbound_section(&scan, &[], &files, "", 10_000).expect("section");
        assert_eq!(full.matches("\n- svc/a.ts:").count(), 10, "{full}");
        assert!(full.contains("(300 in the files of this answer, 300 in the workspace"));
        let tight = unbound_section(&scan, &[], &files, "", 400).expect("section");
        assert!(tight.len() <= 400, "{}", tight.len());
        assert!(tight.matches("\n- svc/a.ts:").count() < 10, "{tight}");
        // Too small for one line: the totals line stands in, never an overlong section.
        let tiny = unbound_section(&scan, &[], &files, "", 100).expect("section");
        assert_eq!(
            tiny,
            "\n*coverage 0.0 %: 300 unbound message-like calls in the workspace*\n"
        );
    }

    #[test]
    fn a_short_queried_name_selects_nothing_by_name() {
        let scan = scan_of(3, "bus.publish(ab)");
        let section = unbound_section(&scan, &[], &[], "ab", 3000).expect("section");
        assert!(!section.contains("svc/a.ts"), "{section}");
        let named = unbound_section(&scan, &[], &[], "bus_publish", 3000).expect("section");
        assert!(named.contains("3 match the queried name"), "{named}");
    }

    #[test]
    fn words_that_are_not_names_are_masked_and_the_rest_is_kept() {
        let token = ["abcd1234", "efgh5678", "ijkl9012"].concat();
        let shown = printable_text(&format!("bus.publish(name, '{token}')"));
        assert_eq!(
            shown,
            "bus.publish(name, '[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]')"
        );
    }
}
