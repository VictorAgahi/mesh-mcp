//! The broker-agnostic scan behind `mesh-mcp coverage` and the "message-like calls the graph did
//! not bind" section of `analyze_impact` and `trace_flow`: publish / consume-like call sites found
//! in the source, paired one to one with the producer and consumer sites the event graph holds.

use crate::indexer::WorkspaceIndexer;
use mesh_core::config::{
    file_pattern_matches, file_pattern_selects, missing_secret_excludes, Config, CoverageCandidate,
    CoverageConfig, CoverageIgnore, CoverageIgnoreRule,
};
use mesh_core::config_values::mask_placeholder_defaults;
use mesh_core::member_consts::{literal_is_credential, name_is_printable};
use mesh_core::vfs::DifferentialVfs;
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

/// A call the table matches that is noise, not a message site. `pattern` is anchored at the
/// start of the match and tested on the ORIGINAL source (the masked copy has the string
/// contents blanked, and a lifecycle name is one). With `exempt_receivers`, a receiver whose name
/// holds one of [`MESSAGE_RECEIVER_WORDS`] keeps the call a candidate: `consumer.on('data', ...)`
/// is a Kafka consumer, not a stream. JavaScript and TypeScript only; a decoy that must stay a
/// candidate is tested next to every row (`noise_rows_drop_their_calls_and_keep_the_decoys`).
pub(crate) struct NoiseRow {
    pattern: &'static str,
    exempt_receivers: bool,
}

pub(crate) const NOISE_ROWS: &[NoiseRow] = &[
    // stream / process / socket lifecycle: `readStream.on('data', ...)`, `process.once('SIGTERM', ...)`.
    // `connect`, `disconnect` and `message` are not listed: they can carry a message.
    NoiseRow {
        pattern: r#"^(?:\?\.|\.)\s*(?:on|once)\s*\(\s*['"`](?:data|end|error|close|finish|drain|readable|exit|SIGINT|SIGTERM|timeout)['"`]"#,
        exempt_receivers: true,
    },
    // BullMQ / Bull worker and queue lifecycle: `worker.on('completed', ...)`
    NoiseRow {
        pattern: r#"^(?:\?\.|\.)\s*(?:on|once)\s*\(\s*['"`](?:completed|failed|progress|active|stalled|drained|waiting)['"`]"#,
        exempt_receivers: true,
    },
    // rxjs: a `.subscribe()` with no argument only starts the stream. A `.subscribe(fn)` is NOT
    // dropped: `eventBus.ofType(X).pipe(...).subscribe(e => ...)` is a real consumer.
    NoiseRow {
        pattern: r"^(?:\?\.|\.)\s*subscribe\s*\(\s*\)",
        exempt_receivers: false,
    },
];

/// Words that make a receiver a message carrier (matched case-insensitively inside its name).
pub(crate) const MESSAGE_RECEIVER_WORDS: &[&str] = &[
    "bus",
    "event",
    "emitter",
    "consumer",
    "subscriber",
    "queue",
    "kafka",
    "broker",
    "channel",
];

pub(crate) static NOISE_COMPILED: LazyLock<Vec<(&'static NoiseRow, Regex)>> = LazyLock::new(|| {
    NOISE_ROWS
        .iter()
        // Constant table covered by a test, as `COMPILED`.
        .filter_map(|row| Regex::new(row.pattern).ok().map(|re| (row, re)))
        .collect()
});

/// Source read from the start of a match to test a [`NoiseRow`].
const NOISE_LOOKAHEAD: usize = 200;

/// Whether the match at `at` is a [`NoiseRow`] call (JavaScript and TypeScript only).
fn is_noise(src: &[u8], masked: &str, at: usize) -> bool {
    // Offsets come from the lossy text of the masked copy: out of range only for invalid UTF-8.
    let Some(ahead) = src.get(at..src.len().min(at + NOISE_LOOKAHEAD)) else {
        return false;
    };
    let ahead = String::from_utf8_lossy(ahead);
    let carrier = || {
        receiver_before(masked, at).is_some_and(|r| {
            let lower = r.to_ascii_lowercase();
            MESSAGE_RECEIVER_WORDS.iter().any(|w| lower.contains(w))
        })
    };
    NOISE_COMPILED
        .iter()
        .any(|(row, re)| re.is_match(&ahead) && !(row.exempt_receivers && carrier()))
}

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
    /// The `[[coverage.candidates]]` row that found it (the built-in table did not).
    pub(crate) declared: Option<usize>,
}

/// A `[[coverage.candidates]]` row, compiled.
pub(crate) struct DeclaredRow {
    pub(crate) idx: usize,
    pub(crate) re: Regex,
    file_pattern: Option<String>,
}

/// The declared rows of `config`; a regex that does not compile (the config loader refuses
/// one) is left out.
pub(crate) fn declared_rows(rows: &[CoverageCandidate]) -> Vec<DeclaredRow> {
    rows.iter()
        .enumerate()
        .filter_map(|(idx, r)| {
            Some(DeclaredRow {
                idx,
                re: Regex::new(&r.regex).ok()?,
                file_pattern: r.file_pattern.clone(),
            })
        })
        .collect()
}

/// How a source line becomes the text of a candidate: [`clip`] for the CLI, [`shown_line`] for
/// an answer to an agent.
pub(crate) type Shape = fn(&str) -> String;

/// Candidate lines of one file: line number to its trimmed text.
#[cfg(test)]
pub(crate) fn scan_source(src: &[u8], lang: Lang) -> BTreeMap<usize, String> {
    scan_source_with(src, lang, clip, &[])
        .0
        .into_iter()
        .map(|(line, (text, _))| (line, text))
        .collect()
}

/// Candidate lines of one file: line to its text and the declared row that found it.
pub(crate) type FoundLines = BTreeMap<usize, (String, Option<usize>)>;

/// Candidate lines of one file with the declared row that found each (`None`: the built-in
/// table), and how many lines only a noise row matched (dropped, never candidates). `declared`
/// are the rows whose `file_pattern` selects this file; a line the table finds is never credited
/// to a declared row.
pub(crate) fn scan_source_with(
    src: &[u8],
    lang: Lang,
    shape: Shape,
    declared: &[(usize, &Regex)],
) -> (FoundLines, usize) {
    let masked_bytes = mask(src, lang);
    let masked = String::from_utf8_lossy(&masked_bytes);
    let mut starts = vec![0usize];
    starts.extend(masked.match_indices('\n').map(|(i, _)| i + 1));
    let original = String::from_utf8_lossy(src);
    let lines: Vec<&str> = original.split('\n').collect();
    let mut out = BTreeMap::new();
    let mut dropped: BTreeSet<usize> = BTreeSet::new();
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
            if lang == Lang::JsTs && is_noise(src, &masked, m.start()) {
                dropped.insert(line);
                continue;
            }
            let shown = lines.get(line - 1).map_or("", |l| l.trim());
            out.entry(line).or_insert_with(|| (shape(shown), None));
        }
    }
    for (idx, re) in declared {
        for m in re.find_iter(&masked) {
            let line = starts.partition_point(|&s| s <= m.start());
            let shown = lines.get(line - 1).map_or("", |l| l.trim());
            out.entry(line)
                .or_insert_with(|| (shape(shown), Some(*idx)));
        }
    }
    let noise = dropped.iter().filter(|l| !out.contains_key(*l)).count();
    (out, noise)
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

#[cfg(test)]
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
    /// Edited since the index read them: their lines no longer match the graph's.
    pub(crate) changed: usize,
    /// Absent from the index's files (a line-length or binary guard rejected them, or they are newer than the index):
    /// not "changed", the index never held them.
    pub(crate) unread: usize,
    /// Candidate lines only a noise row matched (lifecycle names, rxjs), per root index: dropped,
    /// and said so in every report.
    pub(crate) noise_by_root: BTreeMap<usize, usize>,
}

pub(crate) enum Scanned {
    Other,
    Test,
    Generated,
    Capped,
    Changed,
    Unread,
    /// The candidates of one file of root `root`, and the lines the noise rows dropped from it.
    Found {
        root: usize,
        candidates: Vec<Candidate>,
        noise: usize,
    },
}

/// `(mtime_nanos, size)` of the files the last index read (`DifferentialVfs::stats`).
pub(crate) type IndexedStats = HashMap<PathBuf, (u128, u64)>;

pub(crate) fn scan_one(
    repo: mesh_core::types::RepoId,
    file: &Path,
    root: &Path,
    base: &Path,
    shape: Shape,
    indexed: Option<&IndexedStats>,
    declared: &[DeclaredRow],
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
        Ok(meta) if meta.len() <= AstGuard::MAX_FILE_SIZE_BYTES => {
            // A file edited since the index read it would report shifted lines as unbound.
            match indexed.map(|i| i.get(file)) {
                Some(None) => return Scanned::Unread,
                Some(Some(st)) if st != &DifferentialVfs::stat_of(&meta) => {
                    return Scanned::Changed
                }
                _ => {}
            }
        }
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
    let file_text = file.to_string_lossy();
    let rows: Vec<(usize, &Regex)> = declared
        .iter()
        .filter(|r| {
            r.file_pattern
                .as_deref()
                .is_none_or(|fp| file_pattern_selects(fp, &file_text))
        })
        .map(|r| (r.idx, &r.re))
        .collect();
    let (found, noise) = scan_source_with(&src, lang, shape, &rows);
    Scanned::Found {
        root: repo as usize,
        candidates: found
            .into_iter()
            .map(|(line, (text, declared))| Candidate {
                root: repo as usize,
                path: path.clone(),
                file: file.to_path_buf(),
                line,
                text,
                declared,
            })
            .collect(),
        noise,
    }
}

pub(crate) fn scan_files_with(
    files: &[(mesh_core::types::RepoId, PathBuf)],
    roots: &[PathBuf],
    base: &Path,
    shape: Shape,
    indexed: Option<&IndexedStats>,
    declared: &[DeclaredRow],
) -> (Vec<Candidate>, ScanTally) {
    let results: Vec<Scanned> = files
        .par_iter()
        .filter_map(|(repo, file)| {
            let root = roots.get(*repo as usize)?;
            Some(scan_one(*repo, file, root, base, shape, indexed, declared))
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
            Scanned::Changed => tally.changed += 1,
            Scanned::Unread => tally.unread += 1,
            Scanned::Found {
                root,
                candidates,
                noise,
            } => {
                out.extend(candidates);
                if noise > 0 {
                    *tally.noise_by_root.entry(root).or_default() += noise;
                }
            }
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
/// Entry text is compared in the shape `shape` gave the candidates.
pub(crate) fn resolve_ignores_with(
    candidates: &[Candidate],
    ignores: &[CoverageIgnore],
    shape: Shape,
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
                Some(t) if shape(t.trim()) != candidates[ci].text => Some(format!(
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

/// What one `[[coverage.ignore_rule]]` took out.
#[derive(Debug, Serialize)]
pub(crate) struct RuleOut {
    pub(crate) regex: String,
    pub(crate) file_pattern: Option<String>,
    pub(crate) reason: String,
    /// Candidates this rule removed that no entry before it had removed.
    pub(crate) removed: usize,
}

/// Marks in `ignored` the candidates whose text a rule matches (rules run in order; a candidate
/// already ignored is not counted again) and says how many each rule removed. A regex that does
/// not compile (the config loader refuses one) removes nothing.
pub(crate) fn resolve_rules(
    candidates: &[Candidate],
    ignored: &mut [bool],
    rules: &[CoverageIgnoreRule],
) -> Vec<RuleOut> {
    rules
        .iter()
        .map(|r| {
            let re = Regex::new(&r.regex).ok();
            let mut removed = 0;
            for (c, done) in candidates.iter().zip(ignored.iter_mut()) {
                let selected = r
                    .file_pattern
                    .as_deref()
                    .is_none_or(|fp| file_pattern_selects(fp, &c.file.to_string_lossy()));
                if !*done && selected && re.as_ref().is_some_and(|re| re.is_match(&c.text)) {
                    *done = true;
                    removed += 1;
                }
            }
            RuleOut {
                regex: r.regex.clone(),
                file_pattern: r.file_pattern.clone(),
                reason: r.reason.clone(),
                removed,
            }
        })
        .collect()
}

/// The warning for an explicit `exclude_patterns` that no longer holds the secret defaults: it
/// replaces the default list, so files such as `.env*` or `*.pem` would be indexed.
pub(crate) fn exclude_secret_warning(config: &Config) -> Option<String> {
    let missing = missing_secret_excludes(&config.workspace.exclude_patterns);
    (!missing.is_empty()).then(|| {
        format!(
            "[workspace] exclude_patterns replaces the default list and no longer excludes {}: files of these kinds are indexed; copy the default list (see docs/agent-setup.md) and append",
            missing.join(", ")
        )
    })
}

/// A `file_pattern` that selects none of `files`, one line each, for the patterns, candidate
/// rows and ignore rules of `config`: such an entry does nothing, and nothing else says so. Each
/// construct is tested with the matcher that applies it: contract patterns with the legacy
/// suffix-or-substring one (never a warning for a pattern the extraction applies), the coverage
/// constructs with the stricter [`file_pattern_selects`].
pub(crate) fn unmatched_file_patterns(
    config: &Config,
    files: &[(mesh_core::types::RepoId, PathBuf)],
) -> Vec<String> {
    let patterns = config
        .engines
        .contracts
        .iter()
        .flat_map(|c| &c.patterns)
        .map(|p| {
            (
                format!("[[engines.contracts.patterns]] `{}`", p.name),
                &p.file_pattern,
            )
        });
    let candidates = config.coverage.candidates.iter().map(|c| {
        (
            format!("[[coverage.candidates]] `{}`", c.regex),
            &c.file_pattern,
        )
    });
    let rules = config.coverage.ignore_rule.iter().map(|r| {
        (
            format!("[[coverage.ignore_rule]] `{}`", r.regex),
            &r.file_pattern,
        )
    });
    let paths: Vec<String> = files
        .iter()
        .map(|(_, f)| f.to_string_lossy().into_owned())
        .collect();
    let legacy = patterns.filter_map(|(what, fp)| Some((what, fp.as_deref()?)));
    let strict = candidates
        .chain(rules)
        .filter_map(|(what, fp)| Some((what, fp.as_deref()?)));
    let none_legacy = legacy.filter(|(_, fp)| !paths.iter().any(|p| file_pattern_matches(fp, p)));
    let none_strict = strict.filter(|(_, fp)| !paths.iter().any(|p| file_pattern_selects(fp, p)));
    none_legacy
        .chain(none_strict)
        .map(|(what, fp)| format!("{what}: file_pattern `{fp}` matches no indexed file"))
        .collect()
}

/// What the scan says about the lines its noise rows dropped.
pub(crate) fn noise_sentence(n: usize) -> String {
    format!(" {n} dropped as noise (stream/process/worker lifecycle, rxjs).")
}

/// What the scan says about the candidates `[[coverage.candidates]]` rows added.
pub(crate) fn declared_sentence(added: usize, bound: usize) -> String {
    format!(" {added} added by declared candidate rows, {bound} of them bound.")
}

/// Share of the candidates above which ignores are said loudly (see [`ignored_warning`]).
const IGNORED_LOUD_PERCENT: usize = 30;

pub(crate) fn too_many_ignored(ignored: usize, raw: usize) -> bool {
    ignored * 100 > raw * IGNORED_LOUD_PERCENT
}

/// The sentence that says a coverage number rests on ignores.
pub(crate) fn ignored_warning(
    ignored: usize,
    raw: usize,
    raw_coverage: Option<f64>,
    number: &str,
) -> String {
    format!(
        "{ignored} of {raw} candidates ignored: {number} rests on them; raw coverage {}",
        percent(raw_coverage)
    )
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
    /// Files edited since the index read them, left out: their lines no longer match the graph.
    pub(crate) changed_files: usize,
    /// Files the index never read (line-length or binary guard, or newer than the index), left out.
    pub(crate) unread_files: usize,
    /// Candidate lines the noise rows dropped (lifecycle names, rxjs), over every root.
    pub(crate) noise_dropped: usize,
}

/// The directory candidate paths print relative to, the CLI's: `workspace_root` when it
/// resolved, else the working directory (where the CLI anchors a config it did not find).
fn display_base(config: &Config) -> PathBuf {
    config
        .workspace
        .resolved_workspace_root
        .clone()
        .or_else(|| {
            std::env::current_dir()
                .ok()
                .and_then(|d| dunce::canonicalize(d).ok())
        })
        .unwrap_or_default()
}

/// Scans the crawled files of `roots` for message-like calls and pairs them with the sites of
/// `graph`. With `indexed` (the stats of the files the index read), a file whose stat moved
/// since is counted and left out. The one entry point of the scan; the tools reach it through
/// [`cached_scan`].
pub fn scan_workspace(
    config: &Config,
    roots: &[PathBuf],
    graph: &ContractGraph,
    indexed: Option<&IndexedStats>,
) -> WorkspaceScan {
    let (files, _crawl) = WorkspaceIndexer::crawl_all_counted(config, roots);
    let base = display_base(config);
    let declared = declared_rows(&config.coverage.candidates);
    let (candidates, tally) = scan_files_with(&files, roots, &base, shown_line, indexed, &declared);
    let bound = match_sites(&candidates, &graph_sites(graph))
        .iter()
        .map(Option::is_some)
        .collect();
    WorkspaceScan {
        candidates,
        bound,
        changed_files: tally.changed,
        unread_files: tally.unread,
        noise_dropped: tally.noise_by_root.values().sum(),
    }
}

/// The scan of `snapshot`, computed by the first event query of that snapshot and kept in it:
/// indexing never runs it, a rescan's new snapshot starts empty, and a reader of a settled
/// snapshot takes no lock.
pub fn cached_scan(state: &AppState, snapshot: &MeshSnapshot) -> Arc<WorkspaceScan> {
    snapshot.derived.get_or_compute(|| {
        let started = std::time::Instant::now();
        // An empty VFS (nothing indexed through it) says nothing about which files changed.
        let stats = state.vfs.lock().unwrap_or_else(|e| e.into_inner()).stats();
        let indexed = (!stats.is_empty()).then_some(&stats);
        let scan = scan_workspace(
            &state.config,
            &state.allowed_roots,
            &snapshot.contract_graph,
            indexed,
        );
        tracing::info!(
            target: "mesh::coverage",
            "unbound message-like call scan: {} candidates, {} changed and {} unread files left out, in {:?}",
            scan.candidates.len(),
            scan.changed_files,
            scan.unread_files,
            started.elapsed()
        );
        scan
    })
}

/// Workspace coverage from which an answer lists nothing unless its own files hold unbound calls.
const QUIET_COVERAGE: f64 = 0.90;
/// Most unbound calls of the answer's files listed.
const LISTED_MAX: usize = 10;
/// Most unbound calls elsewhere that match the queried name listed next to an answer's rows.
const ELSEWHERE_MAX: usize = 5;
/// Shortest queried name (separators removed) that selects unbound calls by name.
const NAME_MIN_CHARS: usize = 4;
const REDACTED: &str = "[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]";

/// The identifier words of `text`, lowercase: split at anything but a letter or digit and at
/// camelCase joints, so `invoice.paid`, `invoice_paid` and `billing.invoicePaidPublish` share
/// the words `invoice`, `paid`.
fn tokens(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut cur = String::new();
    for (i, &c) in chars.iter().enumerate() {
        if !c.is_alphanumeric() {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
            continue;
        }
        let prev = i.checked_sub(1).map(|j| chars[j]);
        let next = chars.get(i + 1).copied();
        let joint = c.is_uppercase()
            && prev.is_some_and(|p| {
                p.is_lowercase()
                    || p.is_ascii_digit()
                    || (p.is_uppercase() && next.is_some_and(char::is_lowercase))
            });
        if joint && !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
        cur.extend(c.to_lowercase());
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Whether the words `wanted` appear in `text` one after the other, on word boundaries.
fn has_words(wanted: &[String], text: &str) -> bool {
    !wanted.is_empty() && tokens(text).windows(wanted.len()).any(|w| w == wanted)
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "_-.:/=?&+%@".contains(c)
}

/// `text` with every word that is not a name, or is a credential, replaced.
fn redact_words(text: &str, out: &mut String) {
    let mut rest = text;
    while let Some(first) = rest.chars().next() {
        let end = rest
            .find(|c: char| is_word_char(c) != is_word_char(first))
            .unwrap_or(rest.len());
        let (piece, tail) = rest.split_at(end);
        if is_word_char(first) && (!name_is_printable(piece) || literal_is_credential(piece)) {
            out.push_str(REDACTED);
        } else {
            out.push_str(piece);
        }
        rest = tail;
    }
}

/// A source line with its secrets taken out: placeholder defaults masked, a string literal that
/// is a credential replaced whole, and every word that is not a name replaced.
/// shortcut: a quote escaped inside a literal ends it early; the pieces are still tested as words.
fn redact(line: &str) -> String {
    let masked = mask_placeholder_defaults(line);
    let mut out = String::with_capacity(masked.len());
    let mut rest: &str = &masked;
    while let Some(at) = rest.find(['\'', '"', '`']) {
        redact_words(&rest[..at], &mut out);
        let quote = rest[at..].chars().next().unwrap_or('"');
        let after = &rest[at + 1..];
        let end = after.find(quote);
        let content = end.map_or(after, |e| &after[..e]);
        out.push(quote);
        if literal_is_credential(content) {
            out.push_str(REDACTED);
        } else {
            redact_words(content, &mut out);
        }
        match end {
            Some(e) => {
                out.push(quote);
                rest = &after[e + 1..];
            }
            None => rest = "",
        }
    }
    redact_words(rest, &mut out);
    out
}

/// A source line as an answer may print it: secrets taken out BEFORE the clip, so the clip
/// never shows half of one, and a word the clip would cut dropped whole.
pub(crate) fn shown_line(line: &str) -> String {
    let text = redact(line.trim());
    let Some((cut, _)) = text.char_indices().nth(TEXT_CHARS) else {
        return text;
    };
    let head = &text[..cut];
    let cuts_a_word = head.chars().last().is_some_and(is_word_char)
        && text[cut..].chars().next().is_some_and(is_word_char);
    let head = if cuts_a_word {
        head.trim_end_matches(is_word_char)
    } else {
        head
    };
    format!("{head}...")
}

/// What an answer says about the files the scan left out: `changed` differ in stat from what the
/// index read, `unread` are absent from the index (a line-length or binary guard, or created since).
fn changed_note(changed: usize, unread: usize) -> String {
    let mut out = String::new();
    if changed > 0 {
        out.push_str(&format!(
            "\n*{changed} files changed since the last index were not scanned.*\n"
        ));
    }
    if unread > 0 {
        out.push_str(&format!(
            "\n*{unread} files the index did not read (line-length or binary guard, or new since the last index) were not scanned.*\n"
        ));
    }
    out
}

/// The "message-like calls the graph did not bind" section of an event answer, or `None` when
/// the workspace has nothing unbound to say. `files` are the files the answer shows, in answer
/// order; with none (a zero-result answer) the unbound calls whose words hold the queried `name`
/// are listed instead, and next to rows up to [`ELSEWHERE_MAX`] of them from other files. At
/// most `max_bytes` long, whatever the number of candidates.
pub(crate) fn unbound_section(
    scan: &WorkspaceScan,
    coverage_config: &CoverageConfig,
    files: &[PathBuf],
    name: &str,
    max_bytes: usize,
) -> Option<String> {
    let changed = changed_note(scan.changed_files, scan.unread_files);
    let (mut ignored, _) =
        resolve_ignores_with(&scan.candidates, &coverage_config.ignore, shown_line);
    resolve_rules(&scan.candidates, &mut ignored, &coverage_config.ignore_rule);
    let counted: Vec<usize> = (0..scan.candidates.len())
        .filter(|&i| !ignored[i])
        .collect();
    let unbound: Vec<usize> = counted
        .iter()
        .copied()
        .filter(|&i| !scan.bound[i])
        .collect();
    let total = unbound.len();
    let coverage = ratio(counted.len() - total, counted.len());
    let ignored_count = scan.candidates.len() - counted.len();
    let raw = ratio(
        scan.bound.iter().filter(|b| **b).count(),
        scan.candidates.len(),
    );
    let loud = too_many_ignored(ignored_count, scan.candidates.len());
    let (Some(coverage), true) = (coverage, total > 0) else {
        // Nothing unbound left, but a number that rests on ignores is still said.
        let warning = loud.then(|| {
            let w = ignored_warning(
                ignored_count,
                scan.candidates.len(),
                raw,
                "the coverage number",
            );
            format!("\n*{w}.*\n")
        });
        let out = format!("{}{changed}", warning.unwrap_or_default());
        return (!out.is_empty()).then_some(out);
    };
    let mut pct = percent(Some(coverage));
    if loud {
        let w = ignored_warning(ignored_count, scan.candidates.len(), raw, "this number");
        pct = format!("{pct} ({w})");
    } else if ignored_count > 0 {
        pct = format!(
            "{pct} (raw {} before {ignored_count} ignored)",
            percent(raw)
        );
    }
    let declared_added = scan
        .candidates
        .iter()
        .filter(|c| c.declared.is_some())
        .count();
    let declared_bound = (0..scan.candidates.len())
        .filter(|&i| scan.candidates[i].declared.is_some() && scan.bound[i])
        .count();
    let mut facts = String::new();
    if scan.noise_dropped > 0 {
        facts.push_str(&noise_sentence(scan.noise_dropped));
    }
    if declared_added > 0 {
        facts.push_str(&declared_sentence(declared_added, declared_bound));
    }
    let totals_line = format!(
        "\n*coverage {pct}: {total} unbound message-like calls in the workspace (scan reads JS, TS, Python, C#, Go, Rust, Java source; tests and generated files excluded); read the unbound calls with `mesh-mcp coverage`, or grep the event name.{facts}*\n{changed}"
    );
    let facts_line = if facts.is_empty() {
        String::new()
    } else {
        format!("*{}*\n", facts.trim())
    };

    let wanted = tokens(name);
    let name_ok = wanted.concat().chars().count() >= NAME_MIN_CHARS;
    let by_name = |i: usize| name_ok && has_words(&wanted, &scan.candidates[i].text);
    let order: HashMap<&Path, usize> = files
        .iter()
        .enumerate()
        .rev()
        .map(|(i, f)| (f.as_path(), i))
        .collect();
    let mut in_files: Vec<usize> = unbound
        .iter()
        .copied()
        .filter(|&i| order.contains_key(scan.candidates[i].file.as_path()))
        .collect();
    in_files.sort_by_key(|&i| {
        let c = &scan.candidates[i];
        (order[c.file.as_path()], c.line)
    });
    let named: Vec<usize> = unbound
        .iter()
        .copied()
        .filter(|&i| !order.contains_key(scan.candidates[i].file.as_path()) && by_name(i))
        .collect();
    let zero_result = files.is_empty();
    // A well covered workspace says so in one line; only the answer's own files get a list.
    let nothing_to_list = if zero_result {
        named.is_empty() || coverage >= QUIET_COVERAGE
    } else {
        in_files.is_empty() && (named.is_empty() || coverage >= QUIET_COVERAGE)
    };
    if nothing_to_list {
        return Some(totals_line);
    }

    let n = in_files.len();
    let mut header = format!(
        "\nMessage-like calls the graph did not bind ({n} in the files of this answer, {total} in the workspace; coverage {pct}"
    );
    if zero_result {
        header.push_str(&format!("; {} match the queried name", named.len()));
    }
    header.push_str("):\n");
    const CLOSING: &str = "These may publish or consume events this answer does not show: read them, or grep the event name.\n";
    let room = max_bytes.saturating_sub(CLOSING.len() + facts_line.len() + changed.len());
    let mut out = header;
    let mut shown = 0;
    let mut full = false;
    let line_of = |i: usize| {
        let c = &scan.candidates[i];
        format!("- {}:{}  {}\n", c.path, c.line, c.text)
    };
    let first: Vec<usize> = if zero_result {
        named.iter().copied().take(LISTED_MAX).collect()
    } else {
        in_files.iter().copied().take(LISTED_MAX).collect()
    };
    for i in first {
        let line = line_of(i);
        if out.len() + line.len() > room {
            full = true;
            break;
        }
        out.push_str(&line);
        shown += 1;
    }
    if !zero_result && !named.is_empty() && !full {
        let marker = "elsewhere, matching the queried name:\n";
        let mut block = String::new();
        for &i in named.iter().take(ELSEWHERE_MAX) {
            let line = line_of(i);
            if out.len() + marker.len() + block.len() + line.len() > room {
                break;
            }
            block.push_str(&line);
        }
        if !block.is_empty() {
            out.push_str(marker);
            out.push_str(&block);
            shown += block.matches('\n').count();
        }
    }
    if shown == 0 {
        return Some(totals_line);
    }
    out.push_str(CLOSING);
    out.push_str(&facts_line);
    out.push_str(&changed);
    Some(out)
}

/// [`unbound_section`] over the cached scan of `snapshot` and the config's ignores and rules.
pub(crate) fn unbound_section_for(
    state: &AppState,
    snapshot: &MeshSnapshot,
    files: &[PathBuf],
    name: &str,
    max_bytes: usize,
) -> Option<String> {
    let scan = cached_scan(state, snapshot);
    unbound_section(&scan, &state.config.coverage, files, name, max_bytes)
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
                declared: None,
            })
            .collect();
        WorkspaceScan {
            candidates,
            bound: vec![false; n],
            changed_files: 0,
            unread_files: 0,
            noise_dropped: 0,
        }
    }

    const SCOPE: &str = "(scan reads JS, TS, Python, C#, Go, Rust, Java source; tests and generated files excluded)";

    #[test]
    fn at_most_ten_lines_and_never_more_than_the_byte_budget() {
        let scan = scan_of(300, &format!("bus.publish({})", "x".repeat(60)));
        let files = [PathBuf::from("/w/svc/a.ts")];
        let full = unbound_section(&scan, &CoverageConfig::default(), &files, "", 10_000)
            .expect("section");
        assert_eq!(full.matches("\n- svc/a.ts:").count(), 10, "{full}");
        assert!(full.contains("(300 in the files of this answer, 300 in the workspace"));
        let tight =
            unbound_section(&scan, &CoverageConfig::default(), &files, "", 400).expect("section");
        assert!(tight.len() <= 400, "{}", tight.len());
        assert!(tight.matches("\n- svc/a.ts:").count() < 10, "{tight}");
        // Too small for one line: the totals line stands in.
        let tiny =
            unbound_section(&scan, &CoverageConfig::default(), &files, "", 100).expect("section");
        assert!(
            tiny.starts_with("\n*coverage 0.0 %: 300 unbound message-like calls in the workspace"),
            "{tiny}"
        );
        assert!(
            tiny.contains(SCOPE) && tiny.contains("`mesh-mcp coverage`"),
            "{tiny}"
        );
    }

    #[test]
    fn names_match_on_word_boundaries_and_a_short_name_matches_nothing() {
        let scan = scan_of(3, "bus.publish(ab)");
        let none =
            unbound_section(&scan, &CoverageConfig::default(), &[], "ab", 3000).expect("section");
        assert!(!none.contains("svc/a.ts:"), "{none}");
        let named = unbound_section(&scan, &CoverageConfig::default(), &[], "bus_publish", 3000)
            .expect("section");
        assert!(named.contains("3 match the queried name"), "{named}");
        assert!(has_words(
            &tokens("invoice.paid"),
            "billing.invoicePaidPublish(x)"
        ));
        assert!(has_words(&tokens("invoice_paid"), "emit('invoice-paid')"));
        // Inside a longer word is not a match: `order` is not `reorder`.
        assert!(!has_words(&tokens("order"), "bus.reorder(x)"));
        assert!(has_words(&tokens("orderCreated"), "order.created"));
    }

    #[test]
    fn rows_get_name_matches_from_other_files_under_their_own_marker() {
        let mut scan = scan_of(2, "bus.publish(name)");
        scan.candidates.push(Candidate {
            root: 1,
            path: "svc/b.ts".to_string(),
            file: PathBuf::from("/w/svc/b.ts"),
            line: 9,
            text: "billing.invoicePaidPublish(x)".to_string(),
            declared: None,
        });
        scan.bound.push(false);
        let files = [PathBuf::from("/w/svc/a.ts")];
        let text = unbound_section(
            &scan,
            &CoverageConfig::default(),
            &files,
            "invoice.paid",
            3000,
        )
        .expect("section");
        let at = text
            .find("elsewhere, matching the queried name:\n")
            .expect("marker");
        assert!(
            text[..at].contains("- svc/a.ts:1  bus.publish(name)"),
            "{text}"
        );
        assert!(
            text[at..].contains("- svc/b.ts:9  billing.invoicePaidPublish(x)"),
            "{text}"
        );
        assert!(!text[..at].contains("svc/b.ts"), "{text}");
    }

    #[test]
    fn secrets_are_taken_out_before_the_clip_and_a_cut_word_is_dropped() {
        let live = ["sk_li", "ve_abcdefghijklmnop"].concat();
        let test = ["sk_te", "st_4eC39HqLyjWDarjtT1zdp7dc"].concat();
        // The token sits across the 100 characters mark.
        let pad = "a".repeat(80 - "client.send(payload, { apiKey: '".len().min(80));
        let line =
            format!("client.send(payload, {{ {pad}: 1, apiKey: '{test}', other: '{live}' }})");
        let shown = shown_line(&line);
        for part in ["sk_te", "st_4eC", "4eC39", "sk_li", "ve_abc", "abcdefghij"] {
            assert!(!shown.contains(part), "{part}: {shown}");
        }
        // Wherever the literal starts around the 100 characters mark, no part of it shows.
        for k in 38..52 {
            let shown = shown_line(&format!("{}'{test}' + '{live}'", "( ".repeat(k)));
            for part in ["sk_te", "sk_li", "st_4", "ve_a"] {
                assert!(!shown.contains(part), "{k} {part}: {shown}");
            }
        }
        // A word cut by the clip is dropped whole, not shown in part.
        let long = format!("bus.publish({} orders.created.v2)", "word ".repeat(18));
        let cut = shown_line(&long);
        assert!(cut.ends_with("..."), "{cut}");
        assert!(cut.chars().count() <= TEXT_CHARS + 3, "{cut}");
        assert!(!cut.contains("orders"), "{cut}");
    }

    #[test]
    fn words_that_are_not_names_are_masked_and_the_rest_is_kept() {
        let token = ["abcd1234", "efgh5678", "ijkl9012"].concat();
        let shown = shown_line(&format!("bus.publish(name, '{token}')"));
        assert_eq!(
            shown,
            "bus.publish(name, '[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]')"
        );
    }

    #[test]
    fn changed_files_are_reported_in_the_section_and_alone_when_nothing_is_unbound() {
        let mut scan = scan_of(1, "bus.publish(name)");
        scan.changed_files = 2;
        let files = [PathBuf::from("/w/svc/a.ts")];
        let text =
            unbound_section(&scan, &CoverageConfig::default(), &files, "", 3000).expect("section");
        assert!(
            text.contains("2 files changed since the last index were not scanned"),
            "{text}"
        );
        scan.bound[0] = true;
        let alone =
            unbound_section(&scan, &CoverageConfig::default(), &files, "", 3000).expect("note");
        assert_eq!(
            alone,
            "\n*2 files changed since the last index were not scanned.*\n"
        );
    }

    fn rule(regex: &str) -> CoverageConfig {
        CoverageConfig {
            ignore_rule: vec![CoverageIgnoreRule {
                regex: regex.to_string(),
                file_pattern: None,
                reason: "r".to_string(),
            }],
            ..CoverageConfig::default()
        }
    }

    #[test]
    fn the_totals_line_says_what_was_dropped_as_noise_and_added_by_declared_rows() {
        let mut scan = scan_of(3, "bus.publish(x)");
        scan.noise_dropped = 4;
        scan.candidates[0].declared = Some(0);
        scan.candidates[1].declared = Some(0);
        scan.bound[1] = true;
        let text =
            unbound_section(&scan, &CoverageConfig::default(), &[], "", 3000).expect("section");
        assert!(
            text.contains("4 dropped as noise (stream/process/worker lifecycle, rxjs). 2 added by declared candidate rows, 1 of them bound.*"),
            "{text}"
        );
        // Listing an answer's own files: the same facts, once, after the list.
        let files = [PathBuf::from("/w/svc/a.ts")];
        let text =
            unbound_section(&scan, &CoverageConfig::default(), &files, "", 3000).expect("section");
        assert_eq!(text.matches("dropped as noise").count(), 1, "{text}");
        let quiet = scan_of(3, "bus.publish(x)");
        let text =
            unbound_section(&quiet, &CoverageConfig::default(), &[], "", 3000).expect("section");
        assert!(
            !text.contains("dropped as noise") && !text.contains("declared"),
            "{text}"
        );
    }

    #[test]
    fn ignores_that_empty_the_unbound_list_still_say_the_number_rests_on_them() {
        // 5 candidates: 3 ignored by a rule, 2 bound. Nothing unbound is left to list.
        let mut scan = scan_of(5, "bus.publish(x)");
        for c in scan.candidates.iter_mut().take(3) {
            c.text = "audit.publish(x)".to_string();
        }
        scan.bound[3] = true;
        scan.bound[4] = true;
        let text = unbound_section(&scan, &rule("^audit"), &[], "", 3000).expect("section");
        assert!(
            text.contains(
                "3 of 5 candidates ignored: the coverage number rests on them; raw coverage 40.0 %"
            ),
            "{text}"
        );
        // 1 ignored of 5 is not loud and says nothing when nothing is left to list.
        let mut few = scan_of(5, "bus.publish(x)");
        few.candidates[0].text = "audit.publish(x)".to_string();
        few.bound = vec![false, true, true, true, true];
        assert_eq!(unbound_section(&few, &rule("^audit"), &[], "", 3000), None);
    }

    #[test]
    fn whenever_ignores_removed_something_the_coverage_shows_the_raw_number_too() {
        let mut scan = scan_of(10, "bus.publish(x)");
        scan.candidates[0].text = "audit.publish(x)".to_string();
        scan.bound[1] = true;
        let text = unbound_section(&scan, &rule("^audit"), &[], "", 3000).expect("section");
        // 1 of 10 ignored: below the loud line, but the raw coverage is there.
        assert!(
            text.contains("coverage 11.1 % (raw 10.0 % before 1 ignored)"),
            "{text}"
        );
        assert!(!text.contains("rests on them"), "{text}");
    }
}

#[cfg(test)]
mod unread_tests {
    use super::*;

    #[test]
    fn a_file_the_index_never_read_is_not_counted_as_changed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dunce::canonicalize(dir.path()).expect("canonical");
        let mut files = Vec::new();
        for name in ["same.ts", "moved.ts", "never.ts", "long.ts"] {
            let text = if name == "long.ts" {
                format!("const s = '{}';\n", "a".repeat(2000))
            } else {
                "export const x = 1;\n".to_string()
            };
            std::fs::write(root.join(name), text).expect("write");
            files.push((0, root.join(name)));
        }
        let stat =
            |n: &str| DifferentialVfs::stat_of(&std::fs::metadata(root.join(n)).expect("metadata"));
        let indexed: IndexedStats = HashMap::from([
            (root.join("same.ts"), stat("same.ts")),
            (root.join("moved.ts"), (0, 0)),
        ]);
        let scan = |indexed: Option<&IndexedStats>| {
            scan_files_with(
                &files,
                std::slice::from_ref(&root),
                &root,
                shown_line,
                indexed,
                &[],
            )
            .1
        };
        let tally = scan(Some(&indexed));
        assert_eq!((tally.changed, tally.unread), (1, 2));
        // `never.ts` and the long-line file the index could not read are unread; neither is changed or over the cap.
        assert_eq!((tally.changed, tally.unread, tally.not_scanned), (1, 2, 0));
        // Without index stats (the CLI) nothing is left out.
        let tally = scan(None);
        assert_eq!((tally.changed, tally.unread), (0, 0));
    }

    #[test]
    fn the_two_notes_say_what_each_count_is() {
        assert_eq!(changed_note(0, 0), "");
        assert_eq!(
            changed_note(2, 0),
            "\n*2 files changed since the last index were not scanned.*\n"
        );
        assert_eq!(
            changed_note(0, 3),
            "\n*3 files the index did not read (line-length or binary guard, or new since the last index) were not scanned.*\n"
        );
        let both = changed_note(1, 1);
        assert!(
            both.contains("1 files changed since")
                && both.contains("1 files the index did not read")
        );
    }
}
