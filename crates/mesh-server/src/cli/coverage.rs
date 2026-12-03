//! `mesh-mcp coverage`: how many publish / consume-like sites a broker-agnostic scan finds in
//! the source, against how many of them the event graph binds. The setup agent reads the
//! unbound list to learn how this codebase publishes and consumes, writes patterns into
//! `mesh-mcp.toml`, and re-runs until the number is acceptable (docs/agent-configure-events.md).

use crate::indexer::WorkspaceIndexer;
use mesh_core::config::CoverageIgnore;
use mesh_core::config_values::mask_placeholder_defaults;
use mesh_core::member_consts::name_is_printable;
use mesh_core::{is_generated_path, is_test_path, EdgeConfidence, EdgeKind};
use mesh_parsers::AstGuard;
use rayon::prelude::*;
use regex::Regex;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

/// A candidate and a graph site are the same site when they are in the same file and at most
/// this many lines apart (a call can span lines; a decorator sits above its method).
const LINE_WINDOW: usize = 3;
/// Longest candidate text printed, in characters.
const TEXT_CHARS: usize = 100;
/// The exit code of a run below `--min`.
const EXIT_BELOW_MIN: i32 = 2;
/// The exit code of a run that measured nothing: no candidate, or roots that do not expand.
const EXIT_NOTHING_MEASURED: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lang {
    JsTs,
    Python,
    CSharp,
    Go,
    Rust,
    Java,
}

impl Lang {
    fn of(path: &Path) -> Option<Self> {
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
struct Row {
    pattern: &'static str,
    langs: &'static [Lang],
}

/// The whole candidate table. Matching runs on source with comments blanked and string
/// contents blanked (quotes kept), so `// publish(` and `"emit("` never match.
const ROWS: &[Row] = &[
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
const NOISE_RECEIVERS: &[&str] = &["res", "resp", "response", "reply", "rep"];

/// Words that make an otherwise matching decorator, attribute or interface an error handler,
/// not a message handler.
const NOISE_WORDS: &[&str] = &["exception", "error"];

static COMPILED: LazyLock<Vec<(&'static Row, Regex)>> = LazyLock::new(|| {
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
fn mask(src: &[u8], lang: Lang) -> Vec<u8> {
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

fn find(src: &[u8], from: usize, needle: &[u8]) -> Option<usize> {
    src.get(from..)?
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|p| from + p)
}

/// `r"`, `r#"`, `r##"` at `i`, with `r` not the tail of an identifier.
fn is_raw_rust_string(src: &[u8], i: usize) -> bool {
    let prev_ident = i > 0 && (src[i - 1].is_ascii_alphanumeric() || src[i - 1] == b'_');
    if prev_ident && src[i - 1] != b'b' {
        return false;
    }
    let hashes = src[i + 1..].iter().take_while(|&&b| b == b'#').count();
    src.get(i + 1 + hashes) == Some(&b'"')
}

/// Byte length of a char literal (`'a'`, `'\n'`, `'é'`) at the start of `s`, else `None`.
fn char_literal_len(s: &[u8]) -> Option<usize> {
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
struct Candidate {
    /// Index of the root in the workspace's root list.
    root: usize,
    /// Path as printed (relative to the config directory when under it, `/` separators).
    path: String,
    /// Absolute path, to compare with the graph's file paths.
    file: PathBuf,
    line: usize,
    text: String,
}

/// Candidate lines of one file: line number to its trimmed text.
fn scan_source(src: &[u8], lang: Lang) -> BTreeMap<usize, String> {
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
fn receiver_before(masked: &str, at: usize) -> Option<&str> {
    let head = masked.get(..at)?.trim_end();
    let start = head
        .char_indices()
        .rev()
        .find(|(_, c)| !(c.is_alphanumeric() || *c == '_'))
        .map_or(0, |(p, c)| p + c.len_utf8());
    (start < head.len()).then(|| &head[start..])
}

fn clip(line: &str) -> String {
    let mut chars = line.chars();
    let head: String = chars.by_ref().take(TEXT_CHARS).collect();
    if chars.next().is_some() {
        format!("{head}...")
    } else {
        head
    }
}

/// `path` as the agent will open it: relative to `base` with `/` separators when under it.
fn display_path(base: &Path, path: &Path) -> String {
    let shown = path.strip_prefix(base).unwrap_or(path);
    let text = shown.to_string_lossy().replace('\\', "/");
    if text.is_empty() {
        ".".to_string()
    } else {
        text
    }
}

#[derive(Debug, Default)]
struct ScanTally {
    test_files: usize,
    generated_files: usize,
    /// Over the indexer's size, line-length or binary caps: the graph cannot hold them either.
    not_scanned: usize,
}

enum Scanned {
    Other,
    Test,
    Generated,
    Capped,
    Found(Vec<Candidate>),
}

fn scan_one(repo: mesh_core::types::RepoId, file: &Path, root: &Path, base: &Path) -> Scanned {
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

fn scan_files(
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
struct GraphSite {
    file: PathBuf,
    line: usize,
    /// Every edge of the site is `exact`; a `heuristic` one makes the site heuristic.
    exact: bool,
    /// The topic keys of its edges (raw: printed only through [`printable_topic`]).
    topics: BTreeSet<String>,
}

/// The producer and consumer sites the graph holds: the node on the site end of every
/// `Produces` / `Consumes` edge, one per `(file, line)`.
fn graph_sites(graph: &mesh_core::ContractGraph) -> Vec<GraphSite> {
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

/// A topic key as a report may print it: placeholder defaults masked, and nothing that is not
/// a name (a token, a credential-shaped value) shown at all.
fn printable_topic(key: &str) -> String {
    let masked = mask_placeholder_defaults(key);
    if name_is_printable(&masked) {
        masked.into_owned()
    } else {
        "[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]".to_string()
    }
}

/// One graph site binds at most one candidate and a candidate at most one site: the pairs
/// within [`LINE_WINDOW`] are taken nearest first (ties: the earlier candidate line, then the
/// earlier site line). Returns, per candidate, the site it binds.
fn match_sites(candidates: &[Candidate], sites: &[GraphSite]) -> Vec<Option<usize>> {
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

/// More bound sites than this on one topic key is a sign that a pattern captured a receiver
/// or a variable instead of an event name.
const TOPIC_SHARE_WARN: usize = 5;
/// Most topic warnings listed (the total is always printed).
const TOPIC_WARNINGS_SHOWN: usize = 10;

#[derive(Debug, Serialize)]
struct RootReport {
    root: String,
    candidates: usize,
    bound: usize,
    bound_exact: usize,
    bound_heuristic: usize,
    distinct_topics: usize,
    /// `None` with no candidate: nothing to compare.
    coverage: Option<f64>,
}

#[derive(Debug, Serialize)]
struct SiteOut {
    path: String,
    line: usize,
    text: String,
}

#[derive(Debug, Serialize)]
struct IgnoredOut {
    path: String,
    line: usize,
    reason: String,
    /// Why the entry took no effect (no candidate at `path:line`, or its text changed): the
    /// candidate stays counted.
    stale: Option<String>,
}

#[derive(Debug, Serialize)]
struct TopicWarning {
    topic: String,
    sites: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Ok,
    BelowMin,
    /// No counted candidate: the number says nothing about the graph.
    NothingMeasured,
}

#[derive(Debug, Serialize)]
struct Report {
    min: f64,
    status: Status,
    candidates: usize,
    bound: usize,
    bound_exact: usize,
    bound_heuristic: usize,
    distinct_topics: usize,
    coverage: Option<f64>,
    /// Before `[[coverage.ignore]]`: every candidate, every one bound.
    raw_candidates: usize,
    raw_bound: usize,
    raw_coverage: Option<f64>,
    ignored_count: usize,
    roots: Vec<RootReport>,
    unbound_total: usize,
    unbound_shown: usize,
    unbound: Vec<SiteOut>,
    ignored: Vec<IgnoredOut>,
    topic_warnings_total: usize,
    topic_warnings: Vec<TopicWarning>,
    graph_sites_outside_scan: usize,
    test_files_skipped: usize,
    generated_files_skipped: usize,
    files_not_scanned: usize,
}

impl Report {
    fn exit_code(&self) -> i32 {
        match self.status {
            Status::Ok => 0,
            Status::BelowMin => EXIT_BELOW_MIN,
            Status::NothingMeasured => EXIT_NOTHING_MEASURED,
        }
    }
}

/// Which candidate each `[[coverage.ignore]]` entry takes out, and why an entry did nothing.
fn resolve_ignores(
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

/// Compares candidates with graph sites. Pure: no filesystem, no index.
fn build_report(
    candidates: &[Candidate],
    sites: &[GraphSite],
    root_names: &[String],
    ignores: &[CoverageIgnore],
    limit: usize,
    min: f64,
    tally: &ScanTally,
) -> Report {
    let bound = match_sites(candidates, sites);
    let (is_ignored, ignored) = resolve_ignores(candidates, ignores);

    let mut roots: Vec<RootReport> = root_names
        .iter()
        .map(|name| RootReport {
            root: name.clone(),
            candidates: 0,
            bound: 0,
            bound_exact: 0,
            bound_heuristic: 0,
            distinct_topics: 0,
            coverage: None,
        })
        .collect();
    let mut root_topics: Vec<BTreeSet<&str>> = vec![BTreeSet::new(); roots.len()];
    let mut all_topics: BTreeSet<&str> = BTreeSet::new();
    let mut topic_sites: BTreeMap<&str, usize> = BTreeMap::new();
    let (mut counted, mut counted_bound, mut exact) = (0, 0, 0);
    let mut unbound_all = Vec::new();
    for (ci, c) in candidates.iter().enumerate() {
        if is_ignored[ci] {
            continue;
        }
        counted += 1;
        let site = bound[ci].map(|si| &sites[si]);
        if let Some(r) = roots.get_mut(c.root) {
            r.candidates += 1;
            if let Some(s) = site {
                r.bound += 1;
                r.bound_exact += usize::from(s.exact);
                r.bound_heuristic += usize::from(!s.exact);
                root_topics[c.root].extend(s.topics.iter().map(String::as_str));
            }
        }
        match site {
            Some(s) => {
                counted_bound += 1;
                exact += usize::from(s.exact);
                for t in &s.topics {
                    all_topics.insert(t);
                    *topic_sites.entry(t).or_default() += 1;
                }
            }
            None => unbound_all.push(SiteOut {
                path: c.path.clone(),
                line: c.line,
                text: c.text.clone(),
            }),
        }
    }
    for (r, topics) in roots.iter_mut().zip(&root_topics) {
        r.coverage = ratio(r.bound, r.candidates);
        r.distinct_topics = topics.len();
    }
    let mut shared: Vec<TopicWarning> = topic_sites
        .into_iter()
        .filter(|(_, n)| *n > TOPIC_SHARE_WARN)
        .map(|(t, n)| TopicWarning {
            topic: printable_topic(t),
            sites: n,
        })
        .collect();
    shared.sort_by(|a, b| b.sites.cmp(&a.sites).then_with(|| a.topic.cmp(&b.topic)));
    let topic_warnings_total = shared.len();
    shared.truncate(TOPIC_WARNINGS_SHOWN);

    let mut matched_sites = vec![false; sites.len()];
    for si in bound.iter().flatten() {
        matched_sites[*si] = true;
    }
    let coverage = ratio(counted_bound, counted);
    let raw_bound = bound.iter().flatten().count();
    let status = match coverage {
        None => Status::NothingMeasured,
        Some(c) if c >= min => Status::Ok,
        Some(_) => Status::BelowMin,
    };
    let unbound_total = unbound_all.len();
    unbound_all.truncate(limit);
    Report {
        min,
        status,
        candidates: counted,
        bound: counted_bound,
        bound_exact: exact,
        bound_heuristic: counted_bound - exact,
        distinct_topics: all_topics.len(),
        coverage,
        raw_candidates: candidates.len(),
        raw_bound,
        raw_coverage: ratio(raw_bound, candidates.len()),
        ignored_count: candidates.len() - counted,
        roots,
        unbound_total,
        unbound_shown: unbound_all.len(),
        unbound: unbound_all,
        ignored,
        topic_warnings_total,
        topic_warnings: shared,
        graph_sites_outside_scan: matched_sites.iter().filter(|m| !**m).count(),
        test_files_skipped: tally.test_files,
        generated_files_skipped: tally.generated_files,
        files_not_scanned: tally.not_scanned,
    }
}

fn ratio(part: usize, whole: usize) -> Option<f64> {
    (whole > 0).then(|| part as f64 / whole as f64)
}

fn percent(c: Option<f64>) -> String {
    c.map_or_else(|| "n/a".to_string(), |c| format!("{:.1} %", c * 100.0))
}

/// The human text of a report (printed on stderr).
fn render(report: &Report) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Event coverage: publish/consume-like sites found in the source vs sites the graph binds"
    );
    let line = |name: &str, c: usize, b: usize, e: usize, t: usize, cov: Option<f64>| {
        format!(
            "  {name:<40} candidates {c:>5}  bound {b:>5} ({e} exact, {} heuristic)  {t} distinct topics  coverage {}",
            b - e,
            percent(cov)
        )
    };
    for r in &report.roots {
        let _ = writeln!(
            out,
            "{}",
            line(
                &r.root,
                r.candidates,
                r.bound,
                r.bound_exact,
                r.distinct_topics,
                r.coverage
            )
        );
    }
    let _ = writeln!(
        out,
        "{} (raw {} before {} ignored of {})",
        line(
            "TOTAL",
            report.candidates,
            report.bound,
            report.bound_exact,
            report.distinct_topics,
            report.coverage
        ),
        percent(report.raw_coverage),
        report.ignored_count,
        report.raw_candidates
    );
    for w in &report.topic_warnings {
        let _ = writeln!(
            out,
            "warning: topic {} binds {} sites: check the pattern's target group",
            w.topic, w.sites
        );
    }
    if report.topic_warnings_total > report.topic_warnings.len() {
        let _ = writeln!(
            out,
            "warning: {} more topics bind more than {TOPIC_SHARE_WARN} sites each (see --json)",
            report.topic_warnings_total - report.topic_warnings.len()
        );
    }
    if report.unbound_total > 0 {
        let _ = writeln!(
            out,
            "\nUnbound candidates ({} total, {} shown; raise --limit for more):",
            report.unbound_total, report.unbound_shown
        );
        for s in &report.unbound {
            let _ = writeln!(out, "  {}:{}  {}", s.path, s.line, s.text);
        }
    }
    if !report.ignored.is_empty() {
        let _ = writeln!(
            out,
            "\nIgnored by [[coverage.ignore]] ({} entries, {} candidates not counted):",
            report.ignored.len(),
            report.ignored_count
        );
        for i in &report.ignored {
            let stale = i
                .stale
                .as_ref()
                .map_or(String::new(), |s| format!("  [stale, still counted: {s}]"));
            let _ = writeln!(out, "  {}:{}  reason: {}{stale}", i.path, i.line, i.reason);
        }
    }
    let _ = writeln!(
        out,
        "\nGraph sites outside the candidate scan: {}",
        report.graph_sites_outside_scan
    );
    let _ = writeln!(
        out,
        "Not scanned: {} test files, {} generated files, {} files over the indexer's size, line or binary caps",
        report.test_files_skipped, report.generated_files_skipped, report.files_not_scanned
    );
    match report.status {
        Status::NothingMeasured if report.raw_candidates == 0 => {
            let _ = writeln!(
                out,
                "\nnothing measured: 0 candidates in the scanned roots; check `roots` in mesh-mcp.toml"
            );
        }
        Status::NothingMeasured => {
            let _ = writeln!(
                out,
                "\nnothing measured: all {} candidates are ignored by [[coverage.ignore]]; read them again",
                report.raw_candidates
            );
        }
        Status::Ok => {
            let _ = writeln!(out, "\nAt or above {:.2}.", report.min);
        }
        Status::BelowMin => {
            let _ = writeln!(
                out,
                "\nbelow {:.2}: answers about events in this workspace are partial; extend mesh-mcp.toml (see `mesh-mcp agent-guide`)",
                report.min
            );
        }
    }
    out
}

pub struct CoverageCommand;

impl CoverageCommand {
    /// Returns the process exit code: 0 at or above `min`, 2 below, 3 when nothing was
    /// measured (no candidate, or the roots could not be expanded).
    pub fn run(
        config_path: Option<&Path>,
        min: f64,
        json: bool,
        limit: usize,
    ) -> Result<i32, Box<dyn std::error::Error>> {
        if !(0.0..=1.0).contains(&min) {
            return Err(format!("--min must be between 0 and 1, got {min}").into());
        }
        eprintln!("Indexing the workspace and scanning sources for publish/consume sites...");
        let (config, base_dir) = WorkspaceIndexer::discover_config(config_path)?;
        // `resolve_roots` falls back to the config directory when the roots do not expand:
        // that would measure the wrong tree, so it is refused here.
        if let Err(e) = mesh_core::expand_roots(
            &config.workspace.roots,
            &base_dir,
            &config.workspace.workspace_root,
        ) {
            let reason = format!("nothing measured: the roots in mesh-mcp.toml do not expand: {e}");
            if json {
                let mut stdout = std::io::stdout();
                writeln!(
                    stdout,
                    "{}",
                    serde_json::json!({ "status": "nothing_measured", "reason": reason })
                )?;
            } else {
                eprintln!("{reason}");
            }
            return Ok(EXIT_NOTHING_MEASURED);
        }
        let roots = WorkspaceIndexer::resolve_roots(&config, &base_dir);
        // Paths print relative to the workspace root (the standard layout keeps the config in
        // `.agents/` and the roots beside it), else to the config directory.
        let base = config
            .workspace
            .resolved_workspace_root
            .clone()
            .unwrap_or_else(|| dunce::canonicalize(&base_dir).unwrap_or(base_dir));
        let (files, _crawl) = WorkspaceIndexer::crawl_all_counted(&config, &roots);
        let snapshot =
            WorkspaceIndexer::build_snapshot_from_files(&config, &roots, &files, None, None, None);
        let sites = graph_sites(&snapshot.contract_graph);
        let (candidates, tally) = scan_files(&files, &roots, &base);
        let root_names: Vec<String> = roots.iter().map(|r| display_path(&base, r)).collect();
        let report = build_report(
            &candidates,
            &sites,
            &root_names,
            &config.coverage.ignore,
            limit,
            min,
            &tally,
        );
        if json {
            // Commandment 3 exemption: a CLI subcommand, never the JSON-RPC loop.
            let mut stdout = std::io::stdout();
            writeln!(stdout, "{}", serde_json::to_string_pretty(&report)?)?;
        } else {
            eprint!("{}", render(&report));
        }
        Ok(report.exit_code())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;

    fn lines(src: &str, lang: Lang) -> Vec<usize> {
        scan_source(src.as_bytes(), lang).into_keys().collect()
    }

    #[test]
    fn every_table_row_compiles() {
        assert_eq!(COMPILED.len(), ROWS.len());
    }

    #[test]
    fn comments_and_strings_are_not_candidates() {
        let ts = "// bus.publish('a')\n/* bus.emit('b') */\nconst s = \"x.emit(1)\";\nconst t = 'bus.send(2)';\nconst u = `bus.send(3)`;\nbus.publish('real');\n";
        assert_eq!(lines(ts, Lang::JsTs), vec![6]);
        let py = "# bus.publish(1)\nx = \"bus.publish(2)\"\n\"\"\"\nbus.publish(3)\n\"\"\"\nbus.publish(4)\n";
        assert_eq!(lines(py, Lang::Python), vec![6]);
        let rs = "// tx.send(1)\nlet s = \"tx.send(2)\";\nlet r = r#\"tx.send(3)\"#;\nlet c = 'x';\nfn f<'a>(v: &'a str) { tx.send(4); }\n";
        assert_eq!(lines(rs, Lang::Rust), vec![5]);
        let cs = "var s = @\"bus.Publish(1)\";\n// bus.Publish(2)\nawait bus.PublishAsync(msg);\n";
        assert_eq!(lines(cs, Lang::CSharp), vec![3]);
    }

    #[test]
    fn a_multibyte_char_before_the_receiver_does_not_panic() {
        // A BOM or an arrow right before the receiver used to slice inside the character.
        assert_eq!(lines("\u{feff}sock.on(\"x\", f);\n", Lang::JsTs), vec![1]);
        assert_eq!(lines("\u{2192}bus.send(1)\n", Lang::JsTs), vec![1]);
        // The receiver is still read after the character: a response is still skipped.
        assert!(lines("\u{feff}res.send(1)\n", Lang::JsTs).is_empty());
        assert!(lines("\u{2192}res.send(1)\n", Lang::JsTs).is_empty());
    }

    #[test]
    fn generic_idioms_match_and_decoys_do_not() {
        let src = "a.delay(1)\nb.apply_async()\nq.addJob(x)\nsock.on('evt', f)\nsock.on(evt, f)\nserver.listen(3000)\nserver.listen('orders')\n@EventPattern('x')\n@app.errorhandler(404)\nres.send(1)\nlogger.send(2)\nfoo.preprocess(x)\n";
        // 12 lines: matches at 1,2,3,4,7,8,11 (the decoys 5,6,9,10,12 are not).
        // `preprocess` does not end with a verb of the table.
        assert_eq!(lines(src, Lang::JsTs), vec![1, 2, 3, 4, 7, 8, 11]);
    }

    #[test]
    fn csharp_rows_apply_only_to_csharp_and_skip_error_handlers() {
        let src = "[KafkaListener]\nclass C : IConsumer<Order> {}\nclass R : IRequestHandler<Ping> {}\nclass E : IExceptionHandler<Boom> {}\n[ExceptionHandler]\n";
        assert_eq!(lines(src, Lang::CSharp), vec![1, 2, 3]);
        assert!(lines("x[consumerKey] = 1;\n", Lang::JsTs).is_empty());
    }

    #[test]
    fn long_text_is_clipped_to_100_chars() {
        let line = format!("bus.publish('{}')", "a".repeat(200));
        let found = scan_source(line.as_bytes(), Lang::JsTs);
        assert_eq!(found[&1].chars().count(), 103);
        assert!(found[&1].ends_with("..."));
    }

    fn cand(path: &str, line: usize) -> Candidate {
        Candidate {
            root: 0,
            path: path.to_string(),
            file: PathBuf::from(format!("/w/{path}")),
            line,
            text: format!("call at {line}"),
        }
    }

    fn site(path: &str, line: usize) -> GraphSite {
        GraphSite {
            file: PathBuf::from(format!("/w/{path}")),
            line,
            exact: true,
            topics: BTreeSet::from([format!("t{line}")]),
        }
    }

    fn report(cands: &[Candidate], sites: &[GraphSite], ign: &[CoverageIgnore]) -> Report {
        build_report(
            cands,
            sites,
            &["svc".to_string()],
            ign,
            50,
            0.9,
            &ScanTally::default(),
        )
    }

    fn ignore(path: &str, line: usize, text: Option<&str>) -> CoverageIgnore {
        CoverageIgnore {
            path: path.to_string(),
            line,
            text: text.map(str::to_string),
            reason: "not a message".to_string(),
        }
    }

    #[test]
    fn a_site_binds_a_candidate_within_three_lines_only() {
        let cands = [cand("a.ts", 10), cand("a.ts", 20), cand("a.ts", 30)];
        let sites = [site("a.ts", 13), site("a.ts", 16), site("a.ts", 30)];
        let r = report(&cands, &sites, &[]);
        // 10 vs 13: diff 3 binds. 20 vs 16: diff 4 does not. 30 vs 30 binds.
        assert_eq!((r.candidates, r.bound), (3, 2));
        assert_eq!(r.unbound[0].line, 20);
        assert_eq!(r.status, Status::BelowMin);
        // The site at 16 binds nothing: it is outside the candidate scan.
        assert_eq!(r.graph_sites_outside_scan, 1);
    }

    #[test]
    fn one_site_binds_one_candidate_four_consecutive_calls_one_site_is_one_of_four() {
        let cands: Vec<Candidate> = (5..=8).map(|l| cand("a.ts", l)).collect();
        let r = report(&cands, &[site("a.ts", 5)], &[]);
        assert_eq!((r.candidates, r.bound), (4, 1));
        assert_eq!(percent(r.coverage), "25.0 %");
        let unbound: Vec<usize> = r.unbound.iter().map(|s| s.line).collect();
        assert_eq!(unbound, vec![6, 7, 8]);
    }

    #[test]
    fn the_nearest_candidate_wins_then_the_same_line_then_the_earlier_one() {
        // Site at 6, candidates at 5 and 7 (both 1 away): the earlier one binds.
        let r = report(&[cand("a.ts", 5), cand("a.ts", 7)], &[site("a.ts", 6)], &[]);
        assert_eq!(r.unbound[0].line, 7);
        // Site at 6, candidates at 5, 6 and 7: the one on the same line binds.
        let r = report(
            &[cand("a.ts", 5), cand("a.ts", 6), cand("a.ts", 7)],
            &[site("a.ts", 6)],
            &[],
        );
        let unbound: Vec<usize> = r.unbound.iter().map(|s| s.line).collect();
        assert_eq!(unbound, vec![5, 7]);
    }

    #[test]
    fn two_of_three_is_66_7_percent_and_fails() {
        let cands = [cand("a.ts", 1), cand("a.ts", 50), cand("b.ts", 7)];
        let r = report(&cands, &[site("a.ts", 1), site("b.ts", 7)], &[]);
        assert_eq!(percent(r.coverage), "66.7 %");
        assert_eq!(r.exit_code(), 2);
        let text = render(&r);
        assert!(text.contains("a.ts:50"), "{text}");
        assert!(text.contains("below 0.90: answers about events"), "{text}");
    }

    #[test]
    fn exactly_at_min_passes() {
        let cands: Vec<Candidate> = (0..10).map(|i| cand("a.ts", i * 10)).collect();
        let sites: Vec<GraphSite> = (0..9).map(|i| site("a.ts", i * 10)).collect();
        let r = report(&cands, &sites, &[]);
        assert_eq!((r.status, r.exit_code()), (Status::Ok, 0));
    }

    #[test]
    fn no_candidate_measures_nothing_and_exits_3() {
        let r = report(&[], &[site("a.ts", 1)], &[]);
        assert_eq!((r.status, r.exit_code()), (Status::NothingMeasured, 3));
        let text = render(&r);
        assert!(
            text.contains("nothing measured: 0 candidates in the scanned roots; check `roots` in mesh-mcp.toml"),
            "{text}"
        );
        // All candidates ignored is also nothing measured, said differently.
        let r = report(&[cand("a.ts", 1)], &[], &[ignore("a.ts", 1, None)]);
        assert_eq!(r.exit_code(), 3);
        assert!(render(&r).contains("all 1 candidates are ignored"));
    }

    #[test]
    fn an_ignored_candidate_leaves_the_denominator_and_raw_coverage_is_shown() {
        let cands = [cand("a.ts", 1), cand("a.ts", 50)];
        let r = report(&cands, &[site("a.ts", 1)], &[ignore("a.ts", 50, None)]);
        assert_eq!((r.candidates, r.bound), (1, 1));
        assert_eq!(r.exit_code(), 0);
        let text = render(&r);
        assert!(text.contains("a.ts:50  reason: not a message"), "{text}");
        // 100 % after the ignore, 50 % before it.
        assert!(
            text.contains("coverage 100.0 % (raw 50.0 % before 1 ignored of 2)"),
            "{text}"
        );
        assert_eq!((r.raw_candidates, r.raw_bound, r.ignored_count), (2, 1, 1));
    }

    #[test]
    fn an_ignore_entry_matching_nothing_is_flagged_stale_and_ignores_nothing() {
        let r = report(
            &[cand("a.ts", 1)],
            &[site("a.ts", 1)],
            &[ignore("gone.ts", 9, None)],
        );
        assert!(render(&r).contains("gone.ts:9  reason: not a message  [stale, still counted: no candidate at this path:line]"));
        assert_eq!(r.candidates, 1);
    }

    #[test]
    fn an_ignore_entry_whose_text_changed_is_stale_and_the_call_stays_counted() {
        let cands = [cand("a.ts", 1), cand("a.ts", 50)];
        let sites = [site("a.ts", 1)];
        let same = report(&cands, &sites, &[ignore("a.ts", 50, Some("call at 50"))]);
        assert_eq!(same.candidates, 1);
        let moved = report(&cands, &sites, &[ignore("a.ts", 50, Some("health()"))]);
        assert_eq!(moved.candidates, 2);
        let text = render(&moved);
        assert!(
            text.contains("[stale, still counted: the line is now `call at 50`"),
            "{text}"
        );
    }

    #[test]
    fn the_quality_of_the_binding_is_counted_and_a_shared_topic_is_warned() {
        let mut exact = site("a.ts", 10);
        exact.topics = BTreeSet::from(["orders.created".to_string()]);
        let mut heuristic = site("a.ts", 20);
        heuristic.exact = false;
        heuristic.topics = BTreeSet::from(["orders.paid".to_string()]);
        let r = report(
            &[cand("a.ts", 10), cand("a.ts", 20)],
            &[exact, heuristic],
            &[],
        );
        assert_eq!(
            (r.bound_exact, r.bound_heuristic, r.distinct_topics),
            (1, 1, 2)
        );
        assert!(r.topic_warnings.is_empty());
        assert!(render(&r).contains("bound     2 (1 exact, 1 heuristic)  2 distinct topics"));

        // Seven sites on the topic `bus`: a pattern captured the receiver, not an event name.
        let cands: Vec<Candidate> = (0..7).map(|i| cand("a.ts", i * 10)).collect();
        let sites: Vec<GraphSite> = (0..7)
            .map(|i| GraphSite {
                topics: BTreeSet::from(["bus".to_string()]),
                ..site("a.ts", i * 10)
            })
            .collect();
        let r = report(&cands, &sites, &[]);
        assert_eq!(r.distinct_topics, 1);
        assert!(render(&r)
            .contains("warning: topic bus binds 7 sites: check the pattern's target group"));
        // Five sites is not yet a warning.
        let r = report(&cands[..5], &sites[..5], &[]);
        assert!(r.topic_warnings.is_empty());
    }

    #[test]
    fn a_topic_that_is_not_a_name_is_never_printed() {
        let secret = ["postgres://u:", "pw@h/x"].concat();
        assert_eq!(
            printable_topic(&secret),
            "[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]"
        );
        assert_eq!(printable_topic("orders.created"), "orders.created");
    }

    #[test]
    fn the_unbound_list_is_capped_with_the_total_said() {
        let cands: Vec<Candidate> = (0..5).map(|i| cand("a.ts", i * 10)).collect();
        let r = build_report(
            &cands,
            &[],
            &["svc".to_string()],
            &[],
            2,
            0.9,
            &ScanTally::default(),
        );
        assert_eq!((r.unbound_total, r.unbound_shown), (5, 2));
        assert!(render(&r).contains("5 total, 2 shown"));
    }
}
