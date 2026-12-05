//! `mesh-mcp coverage`: how many publish / consume-like sites a broker-agnostic scan finds in
//! the source, against how many of them the event graph binds. The setup agent reads the
//! unbound list to learn how this codebase publishes and consumes, writes patterns into
//! `mesh-mcp.toml`, and re-runs until the number is acceptable (docs/agent-configure-events.md).

use crate::coverage_scan::*;
use crate::indexer::WorkspaceIndexer;
use mesh_core::config::CoverageConfig;
use mesh_core::config_values::mask_placeholder_defaults;
use mesh_core::member_consts::name_is_printable;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

/// The exit code of a run below `--min`.
const EXIT_BELOW_MIN: i32 = 2;
/// The exit code of a run that measured nothing: no candidate, or roots that do not expand.
const EXIT_NOTHING_MEASURED: i32 = 3;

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
    /// Before the ignores of `[coverage]`: what the scan found in this root.
    raw_candidates: usize,
    raw_coverage: Option<f64>,
    ignored: usize,
    /// Candidate lines only a noise row matched (lifecycle names, rxjs): dropped.
    noise_dropped: usize,
}

/// One `[[coverage.candidates]]` row and what it added.
#[derive(Debug, Serialize)]
struct DeclaredOut {
    regex: String,
    file_pattern: Option<String>,
    reason: String,
    /// Candidates only this row found (the built-in table did not).
    added: usize,
    /// Of those, how many the graph binds.
    bound: usize,
}

#[derive(Debug, Serialize)]
struct SiteOut {
    path: String,
    line: usize,
    text: String,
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
    /// Set when the ignores remove more than 30 % of the candidates.
    ignored_warning: Option<String>,
    /// Whether the ignores remove more than 30 % of the candidates: the coverage rests on them.
    ignores_dominate: bool,
    /// Candidate lines only a noise row matched (lifecycle names, rxjs), over every root: dropped.
    noise_dropped: usize,
    roots: Vec<RootReport>,
    unbound_total: usize,
    unbound_shown: usize,
    unbound: Vec<SiteOut>,
    ignored: Vec<IgnoredOut>,
    ignore_rules: Vec<RuleOut>,
    declared_candidates: Vec<DeclaredOut>,
    /// A `file_pattern` that matches no indexed file.
    pattern_warnings: Vec<String>,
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

/// Compares candidates with graph sites. Pure: no filesystem, no index.
fn build_report(
    candidates: &[Candidate],
    sites: &[GraphSite],
    root_names: &[String],
    cov: &CoverageConfig,
    limit: usize,
    min: f64,
    tally: &ScanTally,
) -> Report {
    let bound = match_sites(candidates, sites);
    let (mut is_ignored, ignored) = resolve_ignores_with(candidates, &cov.ignore, shown_line);
    let ignore_rules = resolve_rules(candidates, &mut is_ignored, &cov.ignore_rule);
    let mut declared_candidates: Vec<DeclaredOut> = cov
        .candidates
        .iter()
        .map(|c| DeclaredOut {
            regex: c.regex.clone(),
            file_pattern: c.file_pattern.clone(),
            reason: c.reason.clone(),
            added: 0,
            bound: 0,
        })
        .collect();

    let mut roots: Vec<RootReport> = root_names
        .iter()
        .enumerate()
        .map(|(idx, name)| RootReport {
            root: name.clone(),
            candidates: 0,
            bound: 0,
            bound_exact: 0,
            bound_heuristic: 0,
            distinct_topics: 0,
            coverage: None,
            raw_candidates: 0,
            raw_coverage: None,
            ignored: 0,
            noise_dropped: tally.noise_by_root.get(&idx).copied().unwrap_or(0),
        })
        .collect();
    let mut root_raw_bound = vec![0usize; roots.len()];
    let mut root_topics: Vec<BTreeSet<&str>> = vec![BTreeSet::new(); roots.len()];
    let mut all_topics: BTreeSet<&str> = BTreeSet::new();
    let mut topic_sites: BTreeMap<&str, usize> = BTreeMap::new();
    let (mut counted, mut counted_bound, mut exact) = (0, 0, 0);
    let mut unbound_all = Vec::new();
    for (ci, c) in candidates.iter().enumerate() {
        if let Some(r) = roots.get_mut(c.root) {
            r.raw_candidates += 1;
            r.ignored += usize::from(is_ignored[ci]);
            root_raw_bound[c.root] += usize::from(bound[ci].is_some());
        }
        if let Some(d) = c.declared.and_then(|i| declared_candidates.get_mut(i)) {
            d.added += 1;
            d.bound += usize::from(bound[ci].is_some());
        }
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
    for ((r, topics), raw_bound) in roots.iter_mut().zip(&root_topics).zip(&root_raw_bound) {
        r.coverage = ratio(r.bound, r.candidates);
        r.raw_coverage = ratio(*raw_bound, r.raw_candidates);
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
    let ignored_count = candidates.len() - counted;
    let raw_coverage = ratio(raw_bound, candidates.len());
    let ignores_dominate = too_many_ignored(ignored_count, candidates.len());
    let ignored_warning = ignores_dominate.then(|| {
        ignored_warning(
            ignored_count,
            candidates.len(),
            raw_coverage,
            "the number below",
        )
    });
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
        raw_coverage,
        ignored_count,
        ignored_warning,
        ignores_dominate,
        noise_dropped: tally.noise_by_root.values().sum(),
        roots,
        unbound_total,
        unbound_shown: unbound_all.len(),
        unbound: unbound_all,
        ignored,
        ignore_rules,
        declared_candidates,
        pattern_warnings: Vec::new(),
        topic_warnings_total,
        topic_warnings: shared,
        graph_sites_outside_scan: matched_sites.iter().filter(|m| !**m).count(),
        test_files_skipped: tally.test_files,
        generated_files_skipped: tally.generated_files,
        files_not_scanned: tally.not_scanned,
    }
}

/// The human text of a report (printed on stderr).
fn render(report: &Report) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Event coverage: publish/consume-like sites found in the source vs sites the graph binds"
    );
    if let Some(w) = &report.ignored_warning {
        let _ = writeln!(out, "WARNING: {w}");
    }
    let line = |name: &str, c: usize, b: usize, e: usize, t: usize, cov: Option<f64>| {
        format!(
            "  {name:<40} candidates {c:>5}  bound {b:>5} ({e} exact, {} heuristic)  {t} distinct topics  coverage {}",
            b - e,
            percent(cov)
        )
    };
    for r in &report.roots {
        let raw = if r.ignored > 0 {
            format!(
                " (raw {} before {} ignored of {})",
                percent(r.raw_coverage),
                r.ignored,
                r.raw_candidates
            )
        } else {
            String::new()
        };
        let _ = writeln!(
            out,
            "{}{raw}",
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
    for w in &report.pattern_warnings {
        let _ = writeln!(out, "warning: {w}");
    }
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
            "\nIgnored (per-line entries and rules; {} per-line entries, {} candidates not counted in all):",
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
    if report.noise_dropped > 0 {
        let _ = writeln!(
            out,
            "\n{}",
            noise_sentence(report.noise_dropped).trim_start()
        );
        for r in report.roots.iter().filter(|r| r.noise_dropped > 0) {
            let _ = writeln!(out, "  {}: {}", r.root, r.noise_dropped);
        }
    }
    if !report.ignore_rules.is_empty() {
        let _ = writeln!(out, "\nIgnored by [[coverage.ignore_rule]]:");
        for r in &report.ignore_rules {
            let _ = writeln!(
                out,
                "  {} removed by rule: {}  [regex `{}`{}]",
                r.removed,
                r.reason,
                r.regex,
                r.file_pattern
                    .as_ref()
                    .map_or(String::new(), |f| format!(", file_pattern `{f}`"))
            );
        }
    }
    if !report.declared_candidates.is_empty() {
        let added: usize = report.declared_candidates.iter().map(|d| d.added).sum();
        let bound: usize = report.declared_candidates.iter().map(|d| d.bound).sum();
        let _ = writeln!(
            out,
            "\nDeclared by [[coverage.candidates]]:{}",
            declared_sentence(added, bound)
        );
        for d in &report.declared_candidates {
            let _ = writeln!(
                out,
                "  +{} candidates ({} bound)  reason: {}  [regex `{}`{}]",
                d.added,
                d.bound,
                d.reason,
                d.regex,
                d.file_pattern
                    .as_ref()
                    .map_or(String::new(), |f| format!(", file_pattern `{f}`"))
            );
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
                "\nnothing measured: all {} candidates are ignored (per-line entries and rules); read them again",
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
        let declared = declared_rows(&config.coverage.candidates);
        let (candidates, tally) =
            scan_files_with(&files, &roots, &base, shown_line, None, &declared);
        let root_names: Vec<String> = roots.iter().map(|r| display_path(&base, r)).collect();
        let mut report = build_report(
            &candidates,
            &sites,
            &root_names,
            &config.coverage,
            limit,
            min,
            &tally,
        );
        report.pattern_warnings = unmatched_file_patterns(&config, &files);
        report
            .pattern_warnings
            .extend(exclude_secret_warning(&config));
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
    use mesh_core::config::{Config, CoverageCandidate, CoverageIgnore, CoverageIgnoreRule};
    use regex::Regex;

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
            declared: None,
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
            &CoverageConfig {
                ignore: ign.to_vec(),
                ..CoverageConfig::default()
            },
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
            &CoverageConfig::default(),
            2,
            0.9,
            &ScanTally::default(),
        );
        assert_eq!((r.unbound_total, r.unbound_shown), (5, 2));
        assert!(render(&r).contains("5 total, 2 shown"));
    }

    #[test]
    fn noise_rows_drop_their_calls_and_keep_the_decoys() {
        // Row 1, stream / process / socket lifecycle: dropped. Decoys: a domain event, the
        // lifecycle names that can carry a message (`connect`, `message`), and receivers that
        // carry messages (a node-rdkafka consumer, an event bus).
        let src = "readStream.on('data', f)\nprocess.once(\"SIGTERM\", f)\nsock.on('close', f)\nbus.on('order.created', f)\nsock.on('message', f)\nsock.on('connect', f)\nconsumer.on('data', msg => handle(msg))\nthis.kafkaClient.on('error', f)\neventBus.on('end', f)\nfoo().on('data', f)\n";
        assert_eq!(lines(src, Lang::JsTs), vec![4, 5, 6, 7, 8, 9]);
        // Row 2, BullMQ worker lifecycle: dropped. Decoys: a job event with a domain name, and
        // queue-side receivers (`queueEvents`, `bus`, `queue`).
        let src = "worker.on('completed', f)\nthis.worker.on('failed', f)\nbus.on('order.failed', f)\nqueueEvents.on('completed', f)\nbus.on('failed', f)\nqueue.on('stalled', f)\n";
        assert_eq!(lines(src, Lang::JsTs), vec![3, 4, 5, 6]);
        // Row 3, rxjs `.subscribe()` with no argument: dropped. Decoys: a subscribe with a topic,
        // and a function observer, which is a real consumer (`ofType(X).pipe(...).subscribe(fn)`).
        let src = "obs$.subscribe()\nobs$.subscribe( )\nbus.subscribe('orders')\nthis.eventBus.ofType(X).pipe(filter(e => e.ok)).subscribe(({ entity }) => run(entity))\nsrc$.subscribe(v => use(v))\n";
        assert_eq!(lines(src, Lang::JsTs), vec![3, 4, 5]);
        // The noise rows are JS and TS only: the same text in Python stays.
        assert_eq!(lines("worker.on('failed', f)\n", Lang::Python), vec![1]);
        // A lifecycle line that also publishes stays: the second call is its own match.
        assert_eq!(
            lines("stream.on('data', d => bus.publish(d))\n", Lang::JsTs),
            vec![1]
        );
    }

    #[test]
    fn dropped_noise_lines_are_counted_and_a_kept_line_is_not() {
        let src = "readStream.on('data', f)\nobs$.subscribe()\nstream.on('data', d => bus.publish(d))\nconsumer.on('data', f)\n";
        let (found, noise) = scan_source_with(src.as_bytes(), Lang::JsTs, clip, &[]);
        assert_eq!(found.keys().copied().collect::<Vec<_>>(), vec![3, 4]);
        // Lines 1 and 2 were dropped; line 3 was also matched by a noise row but stays.
        assert_eq!(noise, 2);
    }

    #[test]
    fn every_noise_row_compiles() {
        assert_eq!(NOISE_COMPILED.len(), NOISE_ROWS.len());
    }

    fn declared(regex: &str) -> Vec<DeclaredRow> {
        declared_rows(&[CoverageCandidate {
            regex: regex.to_string(),
            file_pattern: None,
            reason: "own bus".to_string(),
        }])
    }

    #[test]
    fn a_declared_row_adds_candidates_after_masking_and_the_table_keeps_its_own() {
        let src = "emitDomain('order.created', a);\n// emitDomain('commented', b);\nconst s = \"emitDomain(\";\nbus.publish(x); emitDomain('p', c);\n";
        assert!(lines(src, Lang::JsTs) == vec![4]);
        let rows = declared(r"\bemitDomain\s*\(");
        let regexes: Vec<(usize, &Regex)> = rows.iter().map(|r| (r.idx, &r.re)).collect();
        let found = scan_source_with(src.as_bytes(), Lang::JsTs, clip, &regexes);
        let by_line: Vec<(usize, Option<usize>)> =
            found.0.iter().map(|(l, (_, d))| (*l, *d)).collect();
        // Line 4 is found by the table first: it is not credited to the declared row.
        assert_eq!(by_line, vec![(1, Some(0)), (4, None)]);
    }

    #[test]
    fn ignore_rules_count_what_they_remove_and_never_count_a_candidate_twice() {
        let mut cands: Vec<Candidate> = (0..5).map(|i| cand("a.ts", i * 10)).collect();
        for c in &mut cands[..3] {
            c.text = "audit.publish(x)".to_string();
        }
        let rule = |regex: &str, fp: Option<&str>, reason: &str| CoverageIgnoreRule {
            regex: regex.to_string(),
            file_pattern: fp.map(str::to_string),
            reason: reason.to_string(),
        };
        let cov = CoverageConfig {
            ignore: vec![],
            candidates: vec![],
            ignore_rule: vec![
                rule("audit", None, "audit log"),
                rule("audit", None, "again"),
                rule("call", Some("*.go"), "wrong files"),
            ],
        };
        let r = build_report(
            &cands,
            &[],
            &["svc".to_string()],
            &cov,
            50,
            0.9,
            &ScanTally::default(),
        );
        let removed: Vec<usize> = r.ignore_rules.iter().map(|x| x.removed).collect();
        assert_eq!(removed, vec![3, 0, 0]);
        assert_eq!((r.candidates, r.ignored_count), (2, 3));
        let text = render(&r);
        assert!(text.contains("3 removed by rule: audit log"), "{text}");
        assert!(text.contains("0 removed by rule: wrong files"), "{text}");
        // 3 of 5 is above 30 %: the loud line, with the raw coverage (nothing binds: 0.0 %).
        assert_eq!(
            r.ignored_warning.as_deref(),
            Some("3 of 5 candidates ignored: the number below rests on them; raw coverage 0.0 %")
        );
        assert!(
            text.contains("WARNING: 3 of 5 candidates ignored"),
            "{text}"
        );
        assert!(text.contains("(raw 0.0 % before 3 ignored of 5)"), "{text}");
    }

    #[test]
    fn thirty_percent_exactly_is_not_loud_and_declared_rows_are_listed_with_their_count() {
        let mut cands: Vec<Candidate> = (0..10).map(|i| cand("a.ts", i * 10)).collect();
        for c in &mut cands[..3] {
            c.text = "audit.publish(x)".to_string();
        }
        cands[9].declared = Some(0);
        let cov = CoverageConfig {
            ignore: vec![],
            candidates: vec![CoverageCandidate {
                regex: "emitDomain".to_string(),
                file_pattern: Some("*.ts".to_string()),
                reason: "own bus".to_string(),
            }],
            ignore_rule: vec![CoverageIgnoreRule {
                regex: "audit".to_string(),
                file_pattern: None,
                reason: "audit log".to_string(),
            }],
        };
        let r = build_report(
            &cands,
            &[site("a.ts", 90)],
            &["svc".to_string()],
            &cov,
            50,
            0.9,
            &ScanTally::default(),
        );
        assert_eq!(r.ignored_warning, None);
        let text = render(&r);
        assert!(!text.contains("WARNING"), "{text}");
        assert!(
            text.contains("+1 candidates (1 bound)  reason: own bus  [regex `emitDomain`, file_pattern `*.ts`]"),
            "{text}"
        );
        assert_eq!(r.declared_candidates[0].added, 1);
    }

    #[test]
    fn a_pattern_with_no_matching_file_is_warned_and_brace_lists_match() {
        let config = Config::load_from_str(
            "[workspace]\nname = \"w\"\nroots = [\".\"]\n[[coverage.candidates]]\nregex = 'x'\nfile_pattern = \"*.{ts,tsx}\"\nreason = \"r\"\n[[coverage.candidates]]\nregex = 'y'\nfile_pattern = \"*.{go,rs}\"\nreason = \"r\"\n[[coverage.ignore_rule]]\nregex = 'z'\nfile_pattern = \"*.kt, *.tsx\"\nreason = \"r\"\n",
        )
        .expect("config");
        let files = [(0, PathBuf::from("/w/ui/button.tsx"))];
        assert_eq!(
            unmatched_file_patterns(&config, &files),
            vec!["[[coverage.candidates]] `y`: file_pattern `*.{go,rs}` matches no indexed file"]
        );
    }

    #[test]
    fn a_contract_pattern_is_warned_about_like_any_other_rule() {
        let config = Config::load_from_str(
            "[workspace]\nname = \"w\"\nroots = [\".\"]\n[engines.contracts]\nenabled = true\n[[engines.contracts.patterns]]\nname = \"p\"\nkind = \"topic_producer\"\nregex = 'x(.)'\nfile_pattern = \"*.ts\"\n[[coverage.candidates]]\nregex = 'y'\nfile_pattern = \"*.ts\"\nreason = \"r\"\n",
        )
        .expect("config");
        // `ts-utils/a.py` is not a `.ts` file: both rules select nothing and both are warned about.
        let files = [(0, PathBuf::from("/w/ts-utils/a.py"))];
        assert_eq!(
            unmatched_file_patterns(&config, &files),
            vec![
                "[[engines.contracts.patterns]] `p`: file_pattern `*.ts` matches no indexed file",
                "[[coverage.candidates]] `y`: file_pattern `*.ts` matches no indexed file"
            ]
        );
        assert!(
            unmatched_file_patterns(&config, &[(0, PathBuf::from("/w/ts-utils/a.ts"))]).is_empty()
        );
    }

    #[test]
    fn dropped_noise_is_printed_per_root_and_in_the_json() {
        let tally = ScanTally {
            noise_by_root: BTreeMap::from([(0, 7)]),
            ..ScanTally::default()
        };
        let r = build_report(
            &[cand("a.ts", 1)],
            &[],
            &["svc".to_string()],
            &CoverageConfig::default(),
            50,
            0.9,
            &tally,
        );
        assert_eq!((r.noise_dropped, r.roots[0].noise_dropped), (7, 7));
        let text = render(&r);
        assert!(
            text.contains("7 dropped as noise (stream/process/worker lifecycle, rxjs).\n  svc: 7"),
            "{text}"
        );
        assert!(!render(&report(&[cand("a.ts", 1)], &[], &[])).contains("dropped as noise"));
    }
}
