//! `mesh-mcp coverage`: how many publish / consume-like sites a broker-agnostic scan finds in
//! the source, against how many of them the event graph binds. The setup agent reads the
//! unbound list to learn how this codebase publishes and consumes, writes patterns into
//! `mesh-mcp.toml`, and re-runs until the number is acceptable (docs/agent-configure-events.md).

use crate::indexer::WorkspaceIndexer;
use mesh_core::config::CoverageIgnore;
use mesh_core::{is_generated_path, is_test_path, EdgeKind};
use mesh_parsers::AstGuard;
use rayon::prelude::*;
use regex::Regex;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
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
    // a C# class implementing a consumer or handler interface: IConsumer<T>
    Row {
        pattern: r"\bI\w*(?:Consumer|Handler)\s*<",
        langs: &[Lang::CSharp],
    },
];

/// A receiver that is an HTTP response, not a message sender: `res.send(`. One list, matched
/// on the identifier before the dot.
const NOISE_RECEIVERS: &[&str] = &["res", "resp", "response", "reply", "rep"];

/// Words that make an otherwise matching decorator an error handler, not a message handler.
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
            let text = m.as_str();
            let lower = text.to_ascii_lowercase();
            if row.pattern.contains('@') && NOISE_WORDS.iter().any(|w| lower.contains(w)) {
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
    let end = head.len();
    let start = head
        .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
        .map_or(0, |p| p + 1);
    (start < end).then(|| &head[start..end])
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
    /// Over the indexer's size, line-length or binary caps: the graph cannot hold them either.
    not_scanned: usize,
}

fn scan_files(
    files: &[(mesh_core::types::RepoId, PathBuf)],
    roots: &[PathBuf],
    base: &Path,
) -> (Vec<Candidate>, ScanTally) {
    let results: Vec<(Vec<Candidate>, bool, bool)> = files
        .par_iter()
        .filter_map(|(repo, file)| {
            let lang = Lang::of(file)?;
            let root = roots.get(*repo as usize)?;
            let rel = file.strip_prefix(root).unwrap_or(file);
            if is_generated_path(rel) {
                return None;
            }
            if is_test_path(rel) {
                return Some((Vec::new(), true, false));
            }
            let Ok(meta) = std::fs::metadata(file) else {
                return Some((Vec::new(), false, true));
            };
            let src = match std::fs::read(file) {
                Ok(s) if meta.len() <= AstGuard::MAX_FILE_SIZE_BYTES => s,
                _ => return Some((Vec::new(), false, true)),
            };
            let sniff = &src[..src.len().min(AstGuard::BINARY_SNIFF_LEN)];
            let long_line = src
                .split(|&b| b == b'\n')
                .any(|l| l.len() > AstGuard::MAX_LINE_LEN_BYTES);
            if sniff.contains(&0) || long_line {
                return Some((Vec::new(), false, true));
            }
            let path = display_path(base, file);
            let found = scan_source(&src, lang)
                .into_iter()
                .map(|(line, text)| Candidate {
                    root: *repo as usize,
                    path: path.clone(),
                    file: file.clone(),
                    line,
                    text,
                })
                .collect();
            Some((found, false, false))
        })
        .collect();
    let mut tally = ScanTally::default();
    let mut out = Vec::new();
    for (found, test, skipped) in results {
        tally.test_files += usize::from(test);
        tally.not_scanned += usize::from(skipped);
        out.extend(found);
    }
    out.sort_by(|a, b| (&a.path, a.line).cmp(&(&b.path, b.line)));
    (out, tally)
}

/// The producer and consumer sites the graph holds: `(file, line)` of the node on the site
/// end of every `Produces` / `Consumes` edge, sorted and deduplicated.
fn graph_sites(graph: &mesh_core::ContractGraph) -> Vec<(PathBuf, usize)> {
    let mut sites: Vec<(PathBuf, usize)> = graph
        .all_edges()
        .iter()
        .filter_map(|e| {
            let id = match e.kind {
                EdgeKind::Produces => e.from,
                EdgeKind::Consumes => e.to,
                _ => return None,
            };
            let node = graph.get_node(id)?;
            Some((node.file_path.to_path_buf(), node.line_start))
        })
        .collect();
    sites.sort();
    sites.dedup();
    sites
}

#[derive(Debug, Serialize)]
struct RootReport {
    root: String,
    candidates: usize,
    bound: usize,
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
    /// False when no candidate sits at `path:line` (a stale entry).
    matched: bool,
}

#[derive(Debug, Serialize)]
struct Report {
    min: f64,
    candidates: usize,
    bound: usize,
    coverage: Option<f64>,
    pass: bool,
    roots: Vec<RootReport>,
    unbound_total: usize,
    unbound_shown: usize,
    unbound: Vec<SiteOut>,
    ignored: Vec<IgnoredOut>,
    graph_sites_outside_scan: usize,
    test_files_skipped: usize,
    files_not_scanned: usize,
}

/// Compares candidates with graph sites. Pure: no filesystem, no index.
fn build_report(
    candidates: &[Candidate],
    sites: &[(PathBuf, usize)],
    root_names: &[String],
    ignores: &[CoverageIgnore],
    limit: usize,
    min: f64,
    tally: &ScanTally,
) -> Report {
    let mut by_file: HashMap<&Path, Vec<usize>> = HashMap::new();
    for (file, line) in sites {
        by_file.entry(file.as_path()).or_default().push(*line);
    }
    let near = |file: &Path, line: usize| {
        by_file
            .get(file)
            .is_some_and(|ls| ls.iter().any(|l| l.abs_diff(line) <= LINE_WINDOW))
    };
    let mut ignored: Vec<IgnoredOut> = ignores
        .iter()
        .map(|i| IgnoredOut {
            path: i.path.replace('\\', "/"),
            line: i.line,
            reason: i.reason.clone(),
            matched: candidates
                .iter()
                .any(|c| c.path == i.path.replace('\\', "/") && c.line == i.line),
        })
        .collect();
    ignored.sort_by(|a, b| (&a.path, a.line).cmp(&(&b.path, b.line)));
    let is_ignored = |c: &Candidate| ignored.iter().any(|i| i.path == c.path && i.line == c.line);

    let counted: Vec<&Candidate> = candidates.iter().filter(|c| !is_ignored(c)).collect();
    let mut roots: Vec<RootReport> = root_names
        .iter()
        .map(|name| RootReport {
            root: name.clone(),
            candidates: 0,
            bound: 0,
            coverage: None,
        })
        .collect();
    let mut unbound_all = Vec::new();
    for c in &counted {
        let hit = near(&c.file, c.line);
        if let Some(r) = roots.get_mut(c.root) {
            r.candidates += 1;
            r.bound += usize::from(hit);
        }
        if !hit {
            unbound_all.push(SiteOut {
                path: c.path.clone(),
                line: c.line,
                text: c.text.clone(),
            });
        }
    }
    for r in &mut roots {
        r.coverage = ratio(r.bound, r.candidates);
    }
    let total = counted.len();
    let bound = total - unbound_all.len();
    let coverage = ratio(bound, total);
    let outside = sites
        .iter()
        .filter(|(file, line)| {
            !counted
                .iter()
                .any(|c| c.file == *file && c.line.abs_diff(*line) <= LINE_WINDOW)
        })
        .count();
    let unbound_total = unbound_all.len();
    unbound_all.truncate(limit);
    Report {
        min,
        candidates: total,
        bound,
        coverage,
        pass: coverage.is_none_or(|c| c >= min),
        roots,
        unbound_total,
        unbound_shown: unbound_all.len(),
        unbound: unbound_all,
        ignored,
        graph_sites_outside_scan: outside,
        test_files_skipped: tally.test_files,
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
    for r in &report.roots {
        let _ = writeln!(
            out,
            "  {:<40} candidates {:>5}  bound {:>5}  coverage {}",
            r.root,
            r.candidates,
            r.bound,
            percent(r.coverage)
        );
    }
    let _ = writeln!(
        out,
        "  {:<40} candidates {:>5}  bound {:>5}  coverage {}",
        "TOTAL",
        report.candidates,
        report.bound,
        percent(report.coverage)
    );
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
            "\nIgnored by [[coverage.ignore]] ({}), not counted:",
            report.ignored.len()
        );
        for i in &report.ignored {
            let stale = if i.matched {
                ""
            } else {
                "  [matches no candidate: stale entry]"
            };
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
        "Not scanned: {} test files, {} files over the indexer's size, line or binary caps",
        report.test_files_skipped, report.files_not_scanned
    );
    match report.coverage {
        None => {
            let _ = writeln!(out, "\nNo candidate found: nothing to compare.");
        }
        Some(_) if report.pass => {
            let _ = writeln!(out, "\nAt or above {:.2}.", report.min);
        }
        Some(_) => {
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
    /// Returns the process exit code: 0 at or above `min`, 2 below.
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
        let roots = WorkspaceIndexer::resolve_roots(&config, &base_dir);
        let base = dunce::canonicalize(&base_dir).unwrap_or(base_dir);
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
        Ok(if report.pass { 0 } else { EXIT_BELOW_MIN })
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
    fn generic_idioms_match_and_decoys_do_not() {
        let src = "a.delay(1)\nb.apply_async()\nq.addJob(x)\nsock.on('evt', f)\nsock.on(evt, f)\nserver.listen(3000)\nserver.listen('orders')\n@EventPattern('x')\n@app.errorhandler(404)\nres.send(1)\nlogger.send(2)\nfoo.preprocess(x)\n";
        // 12 lines: matches at 1,2,3,4,7,8,11 (the decoys 5,6,9,10,12 are not).
        // `preprocess` does not end with a verb of the table.
        assert_eq!(lines(src, Lang::JsTs), vec![1, 2, 3, 4, 7, 8, 11]);
    }

    #[test]
    fn csharp_rows_apply_only_to_csharp() {
        let src = "[KafkaListener]\nclass C : IConsumer<Order> {}\n";
        assert_eq!(lines(src, Lang::CSharp), vec![1, 2]);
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
            text: "t".to_string(),
        }
    }

    fn report(cands: &[Candidate], sites: &[(&str, usize)], ign: &[CoverageIgnore]) -> Report {
        let sites: Vec<(PathBuf, usize)> = sites
            .iter()
            .map(|(p, l)| (PathBuf::from(format!("/w/{p}")), *l))
            .collect();
        build_report(
            cands,
            &sites,
            &["svc".to_string()],
            ign,
            50,
            0.9,
            &ScanTally::default(),
        )
    }

    #[test]
    fn a_site_binds_a_candidate_within_three_lines_only() {
        let cands = [cand("a.ts", 10), cand("a.ts", 20), cand("a.ts", 30)];
        let r = report(&cands, &[("a.ts", 13), ("a.ts", 16), ("a.ts", 30)], &[]);
        // 10 vs 13: diff 3 binds. 20 vs 16: diff 4 does not. 30 vs 30 binds.
        assert_eq!((r.candidates, r.bound), (3, 2));
        assert_eq!(r.unbound[0].line, 20);
        assert!(!r.pass);
        // The site at 16 binds nothing: it is outside the candidate scan.
        assert_eq!(r.graph_sites_outside_scan, 1);
    }

    #[test]
    fn two_of_three_is_66_7_percent_and_fails() {
        let cands = [cand("a.ts", 1), cand("a.ts", 50), cand("b.ts", 7)];
        let r = report(&cands, &[("a.ts", 1), ("b.ts", 7)], &[]);
        assert_eq!(percent(r.coverage), "66.7 %");
        assert!(!r.pass);
        let text = render(&r);
        assert!(text.contains("a.ts:50"), "{text}");
        assert!(text.contains("below 0.90: answers about events"), "{text}");
    }

    #[test]
    fn exactly_at_min_passes_and_no_candidate_passes() {
        let mut cands: Vec<Candidate> = (0..10).map(|i| cand("a.ts", i * 10)).collect();
        let sites: Vec<(&str, usize)> = (0..9).map(|i| ("a.ts", i * 10)).collect();
        assert!(report(&cands, &sites, &[]).pass);
        cands.clear();
        let r = report(&cands, &[], &[]);
        assert!(r.pass && r.coverage.is_none());
    }

    #[test]
    fn an_ignored_candidate_leaves_the_denominator_and_is_listed_with_its_reason() {
        let cands = [cand("a.ts", 1), cand("a.ts", 50)];
        let ign = [CoverageIgnore {
            path: "a.ts".to_string(),
            line: 50,
            reason: "http response, not a message".to_string(),
        }];
        let r = report(&cands, &[("a.ts", 1)], &ign);
        assert_eq!((r.candidates, r.bound), (1, 1));
        assert!(r.pass);
        let text = render(&r);
        assert!(
            text.contains("a.ts:50  reason: http response, not a message"),
            "{text}"
        );
    }

    #[test]
    fn an_ignore_entry_matching_nothing_is_flagged_stale() {
        let ign = [CoverageIgnore {
            path: "gone.ts".to_string(),
            line: 9,
            reason: "old".to_string(),
        }];
        let r = report(&[cand("a.ts", 1)], &[("a.ts", 1)], &ign);
        assert!(render(&r).contains("gone.ts:9  reason: old  [matches no candidate: stale entry]"));
    }

    #[test]
    fn the_unbound_list_is_capped_with_the_total_said() {
        let cands: Vec<Candidate> = (0..5).map(|i| cand("a.ts", i * 10)).collect();
        let mut r = build_report(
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
        r.unbound.clear();
    }
}
