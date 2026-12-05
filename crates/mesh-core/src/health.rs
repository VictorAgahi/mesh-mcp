use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Most rejected files [`IndexHealth`] remembers by path. Past it the counters
/// keep counting, but only `rejected_overflow` records how many paths were dropped.
pub const MAX_REJECTED_FILES: usize = 10_000;

/// Most rejected files one tool note lists before folding the rest into "and N more".
pub const NOTE_MAX_FILES: usize = 20;

/// Hard byte ceiling of one tool note ([`IndexHealth::scope_note`]).
pub const NOTE_MAX_BYTES: usize = 2 * 1024;

/// Why a file is missing from (or empty in) the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RejectReason {
    /// Over the 384KB/1.5MB size budget.
    Oversized,
    /// A null byte in the first 4KB: binary content.
    Binary,
    /// A line over 1024 bytes (minified or generated code, data blob).
    LongLine,
    /// Syntactic nesting deeper than 64 levels.
    DeepNesting,
    /// Unreadable or not valid UTF-8.
    ReadError,
    /// Passed every guard, but tree-sitter failed twice: indexed with no facts
    /// (full scan) or with its last known-good facts (incremental reload).
    ParseFailed,
}

impl RejectReason {
    pub const ALL: [RejectReason; 6] = [
        RejectReason::Oversized,
        RejectReason::Binary,
        RejectReason::LongLine,
        RejectReason::DeepNesting,
        RejectReason::ReadError,
        RejectReason::ParseFailed,
    ];

    pub fn label(self) -> &'static str {
        match self {
            RejectReason::Oversized => "oversized",
            RejectReason::Binary => "binary",
            RejectReason::LongLine => "long line",
            RejectReason::DeepNesting => "deep nesting",
            RejectReason::ReadError => "unreadable",
            RejectReason::ParseFailed => "parse failed",
        }
    }
}

/// One file the indexer did not fold into the graph, as it was on disk when rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedFile {
    pub path: PathBuf,
    pub reason: RejectReason,
    pub size_bytes: u64,
    /// The measurement that tripped the guard: the longest line in bytes
    /// ([`RejectReason::LongLine`]) or the deepest nesting level
    /// ([`RejectReason::DeepNesting`]); `None` for the other reasons.
    #[serde(default)]
    pub detail: Option<u64>,
}

impl RejectedFile {
    /// One-line reason with its measurement, e.g. `long line (longest 4.2KB)`,
    /// `deep nesting (depth 80)`, `oversized, 1.2 MB`, `binary (null byte)`.
    pub fn describe(&self) -> String {
        match (self.reason, self.detail) {
            (RejectReason::Oversized, _) => {
                format!("oversized, {}", human_size(self.size_bytes))
            }
            (RejectReason::Binary, _) => "binary (null byte)".to_string(),
            (RejectReason::LongLine, Some(len)) => {
                format!("long line (longest {})", human_size(len))
            }
            (RejectReason::DeepNesting, Some(depth)) => format!("deep nesting (depth {depth})"),
            (reason, _) => format!("{}, {}", reason.label(), human_size(self.size_bytes)),
        }
    }
}

/// Counts of what happened to every file the indexer looked at, since the last
/// full rebuild (a fresh boot scan or `mesh-mcp graph` run zeroes it; each
/// incremental reload adds the outcome of the files it reprocessed).
///
/// Exists so a file that didn't make it into the graph is always visible
/// somewhere (`mesh-mcp doctor`, a tool output footer) instead of being
/// indistinguishable from a legitimately empty file — the silent-failure half
/// of idempotence invariant I6. `files_parse_failed` in particular should be
/// at (or very near) zero in practice: `AstGuard::INDEX_PARSE_TIMEOUT_MICROS`
/// gives 2s of headroom, and a file that reaches it survived every pre-parse
/// guard (size, binary sniff, line length, nesting) and still failed a
/// same-thread, uncontended retry.
///
/// Beyond the counters, `rejected` names the files themselves,
/// so a tool can say *which* file in its scope it could not search:
/// sorted by path, one entry per path, at most [`MAX_REJECTED_FILES`]. Unlike
/// the counters it is exact after an incremental reload — every path a reload
/// reprocessed or deleted is replaced by that pass's own outcome
/// ([`IndexHealth::replace_rejected`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexHealth {
    /// Every file the crawler handed to `process_file`, whatever happened next.
    pub files_scanned: usize,
    /// Read, guarded, parsed and folded into the graph — including a file whose
    /// tree-sitter parse failed on the first (contended) attempt but succeeded
    /// on the sequential retry, and one that legitimately produced zero facts.
    pub files_indexed: usize,
    /// Rejected before ever reaching a parser: over the 384KB/1.5MB size budget.
    pub files_rejected_oversized: usize,
    /// Rejected by a lexical pre-check: a null byte in the first 4KB, a line over
    /// 1024 bytes, syntactic nesting over depth 64, or (non-tree-sitter files)
    /// the binary sniff alone.
    pub files_rejected_guard: usize,
    /// The file could not be read (permissions, vanished mid-scan, not valid UTF-8).
    pub files_read_error: usize,
    /// Tree-sitter returned no tree even on a same-thread, uncontended retry —
    /// the file is indexed with zero facts, and this is the one count that
    /// should almost always read zero. See the type's own doc for why.
    pub files_parse_failed: usize,
    /// Every rejected file by path (see the type's doc). Sorted by path, deduplicated.
    #[serde(default)]
    pub rejected: Vec<RejectedFile>,
    /// Rejected paths dropped from `rejected` by the [`MAX_REJECTED_FILES`] cap.
    #[serde(default)]
    pub rejected_overflow: usize,
    /// Files a guard rejected that are not source at all ([`is_non_source`]:
    /// images, fonts, archives, lockfiles, minified bundles). Counted apart from
    /// the rejections above and never listed by path: no search could ever
    /// return them anyway, so listing them was pure noise in `doctor` and in
    /// every tool note (7.0.0 pilot feedback: `yarn.lock` and PNGs as "not indexed").
    #[serde(default)]
    pub files_skipped_non_source: usize,
    /// Files whose call facts (9.0 calls layer) hit a per-file cap: some callables
    /// or call sites of the file were dropped, so a call path through it may be cut.
    /// The current graph's count (set after every reconcile, not accumulated).
    #[serde(default)]
    pub files_call_facts_capped: usize,
    /// Call sites the last calls derive did not resolve, past its whole-graph cap
    /// (`MAX_DERIVED_CALL_SITES`). Set after every reconcile.
    #[serde(default)]
    pub call_sites_skipped: usize,
    /// Go interfaces the last calls derive left without implementations because more
    /// than `MAX_STRUCTURAL_IMPLS` struct types satisfy them: a call path through such
    /// an interface is cut. Set after every reconcile.
    #[serde(default)]
    pub call_interfaces_overflow: usize,
    /// Base-class, embedding and re-export lookups the last calls derive cut at the hop
    /// cap (`MAX_TYPE_HOPS`): a call path through a chain that deep is cut. Set after
    /// every reconcile.
    #[serde(default)]
    pub call_hops_capped: usize,
    /// Go interfaces the last calls derive did not match against struct types because
    /// their repository hit `MAX_STRUCTURAL_PAIRS`. Set after every reconcile.
    #[serde(default)]
    pub call_interfaces_unmatched: usize,
    /// Files on an entry -> producer path whose call sites the indexer could not restore
    /// after an earlier prune (the file no longer reads or parses): their calls are not
    /// resolved. Set after every reconcile.
    #[serde(default)]
    pub call_files_missing_sites: usize,
    /// `[[engines.calls.dispatch]]` rules cut at their edge cap by the last derive: some declared
    /// calls are missing. Set after every reconcile.
    #[serde(default)]
    pub call_dispatch_capped: usize,
    /// `[[engines.calls.dispatch]]` rules in the config that the engine does not read (invalid or
    /// past the 64 rule limit): their declared calls are missing. Set after every reconcile.
    #[serde(default)]
    pub call_dispatch_ignored: usize,
    /// Call sites of an argument-form `[[engines.calls.dispatch]]` rule whose argument names no
    /// target (a variable, a string, a call, a keyword argument): their declared hops are missing.
    /// Set after every reconcile.
    #[serde(default)]
    pub call_dispatch_arg_unresolved: usize,
    /// `[[engines.calls.mark]]` rules cut at their callable cap by the last derive: some declared
    /// entries or sinks are missing. Set after every reconcile.
    #[serde(default)]
    pub call_mark_capped: usize,
    /// `[[engines.calls.mark]]` rules in the config that the engine does not read (invalid or past
    /// the rule limit): their entries and sinks are missing. Set after every reconcile.
    #[serde(default)]
    pub call_mark_ignored: usize,
    /// Java, Go and Python files indexed without call facts because of their path (test
    /// code, generated code, `testing/`, `fixtures/`, `gen/` directories). Counted like
    /// `files_scanned`: by what each scan pass saw.
    #[serde(default)]
    pub files_call_facts_skipped_path: usize,
    /// Wildcard subscriptions (`orders.*`) that hear fewer producers than match them, because
    /// their hub reached `MAX_WILDCARD_PRODUCERS` (the cap is per hub: a name on several
    /// brokers has one hub, so one cap, per broker). Set after every reconcile.
    #[serde(default)]
    pub topic_wildcards_capped: usize,
    /// Files where a SQL scan cap (tokens, sites per file, `VALUES` rows, scanned literals)
    /// dropped events: some outbox / NOTIFY / LISTEN sites are not registered. Counted like
    /// `files_scanned`: by what each scan pass saw.
    #[serde(default)]
    pub files_sql_capped: usize,
    /// SQL outbox inserts and `pg_notify` calls whose key is not a static literal (a bind
    /// parameter, a concatenation, a column): no producer is registered for them, and no key is
    /// made up. Counted like `files_scanned`.
    #[serde(default)]
    pub sql_sites_unresolved: usize,
    /// Configuration files (yaml, properties, ini, dotenv, compose / Kubernetes env lists) with
    /// more entries than the per-file cap: the rest are not available to `${key}` topic
    /// resolution. Counted like `files_scanned`.
    #[serde(default)]
    pub files_config_capped: usize,
    /// Configuration entries dropped by the workspace-wide cap. Set after every fold.
    #[serde(default)]
    pub config_entries_dropped: usize,
    /// Distinct `${key}` topics no configuration value resolved: they stay in the graph under
    /// their placeholder name (never guessed). Set after every reconcile.
    #[serde(default)]
    pub config_topics_unresolved: usize,
    /// Spring Cloud Stream bindings the graph could not read (9.0 T28), over the whole
    /// workspace: recomputed on every reload, never summed.
    pub scs: crate::scs::ScsStats,
    /// Configuration files (yaml) that did not parse: they contribute nothing, so a profile
    /// file next to one is read as weak. Counted like `files_scanned`.
    #[serde(default)]
    pub files_config_parse_failed: usize,
    /// Configuration files that are not valid UTF-8: read with the invalid bytes replaced, so
    /// only the lines that held them are lost. Counted like `files_scanned`.
    #[serde(default)]
    pub files_config_lossy: usize,
    /// Files where the per-file cap on in-process bus sites and schedules (NestJS EventEmitter2
    /// and CQRS, Spring application events, `@Cron` / `@Scheduled`) dropped sites: the sites
    /// past the cap are not registered. Counted like `files_scanned`.
    #[serde(default)]
    pub files_inproc_capped: usize,
    /// Files with more string constants (enum members, `as const` keys, top-level `const`s) than
    /// the per-file cap, or more enum imports than the import cap (9.0 T14): the members past the
    /// cap cannot resolve an enum-member queue name, which then keeps its qualified member key.
    /// Counted like `files_scanned`.
    #[serde(default)]
    pub files_const_capped: usize,
    /// Files where the per-file cap on calls of a declared producer helper
    /// (`[[engines.contracts.producer_calls]]`, 9.0 T14b) dropped sites: the sites past the cap are
    /// not registered. Counted like `files_scanned`.
    #[serde(default)]
    pub files_declared_capped: usize,
    /// Names the calls of a declared producer helper stated that could not be read (a parameter, a
    /// lookup table, a value refused as secret-shaped): no producer is registered for them, which
    /// is not a claim that none exists.
    #[serde(default)]
    pub declared_call_sites_unread: usize,
    /// Producer and consumer sites whose topic literal looked like a credential and was not
    /// registered (9.0 T31).
    #[serde(default)]
    pub credential_topics_refused: usize,
    /// Enum members a queue site cannot choose between, because the declarations its import can
    /// mean give different values: the site resolves to neither and keeps its qualified member key,
    /// `heuristic`. Distinct member paths, set after every fold.
    #[serde(default)]
    pub const_members_conflicting: usize,
    /// Files where the per-file cap on JVM broker sites (Java RabbitMQ, JMS, SQS / SNS, Redis,
    /// NATS, Pub/Sub) dropped sites, or the Java dead-letter destination search of a method hit its
    /// node cap: the sites past the cap are not registered. Counted like
    /// `files_scanned`.
    #[serde(default)]
    pub files_jvm_brokers_capped: usize,
    /// Files where the per-file cap on Python broker sites (RabbitMQ, Redis, NATS, SQS / SNS,
    /// Pub/Sub) dropped sites: the sites past the cap are not registered. Counted like
    /// `files_scanned`.
    #[serde(default)]
    pub files_py_brokers_capped: usize,
    /// Files where the per-file cap on Go broker sites (RabbitMQ, NATS, Redis, SQS / SNS, Pub/Sub)
    /// dropped sites: the sites past the cap are not registered. Counted like `files_scanned`.
    #[serde(default)]
    pub files_go_brokers_capped: usize,
    /// Files where the per-file cap on C# broker sites (MassTransit, NServiceBus, Azure Service
    /// Bus) dropped sites: the sites past the cap are not registered. Counted like
    /// `files_scanned`.
    #[serde(default)]
    pub files_cs_brokers_capped: usize,
    /// Directory symlinks the last full crawl did not follow (cycle or already-walked target,
    /// outside the root, out of depth budget, over the follow cap): files inside the root are
    /// still indexed through their real path; a target outside it is not read. Set after every
    /// full crawl, not accumulated.
    #[serde(default)]
    pub dir_symlinks_not_followed: usize,
    /// Crawl depth limit the last full crawl ran with (`[workspace] crawl_max_depth`); 0 when no
    /// crawl recorded one.
    #[serde(default)]
    pub crawl_depth_limit: usize,
    /// Directories sitting at that limit that hold something: nothing below them was read, so the
    /// index is not complete for them. Set after every full crawl, not accumulated.
    #[serde(default)]
    pub dirs_at_depth_limit: usize,
    /// The first few of them, relative to their root (prefixed with the root's name when the
    /// workspace has several roots), in crawl order.
    #[serde(default)]
    pub dirs_at_depth_limit_sample: Vec<String>,
}

/// Whether `path` is a file no MeshMCP extractor or search reads for meaning:
/// binary assets, archives, lockfiles and generated bundles. Conservative: an
/// unknown extension is *not* non-source.
pub fn is_non_source(path: &Path) -> bool {
    const LOCKFILES: &[&str] = &[
        "yarn.lock",
        "package-lock.json",
        "pnpm-lock.yaml",
        "npm-shrinkwrap.json",
        "bun.lockb",
        "Cargo.lock",
        "poetry.lock",
        "Pipfile.lock",
        "uv.lock",
        "Gemfile.lock",
        "composer.lock",
        "go.sum",
        "gradle.lockfile",
        "Podfile.lock",
    ];
    const EXTENSIONS: &[&str] = &[
        // images
        "png", "jpg", "jpeg", "gif", "webp", "ico", "bmp", "tif", "tiff", "icns", "heic",
        // fonts
        "ttf", "otf", "woff", "woff2", "eot", // archives and packages
        "zip", "gz", "tgz", "bz2", "xz", "7z", "tar", "jar", "war", "aar", "apk", "ipa",
        // media and documents
        "mp3", "mp4", "mov", "wav", "ogg", "webm", "pdf", // office documents
        "doc", "docx", "docm", "xls", "xlsx", "xlsm", "ppt", "pptx", "pptm", "odt", "ods", "odp",
        "epub", "pages", "numbers", // more archives
        "rar", "dmg", "iso", // compiled artifacts
        "so", "dylib", "dll", "exe", "wasm", "class", "pyc", "o", "a", "lockb",
        // generated
        "map",
    ];
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    if LOCKFILES.contains(&name) || name.ends_with(".min.js") || name.ends_with(".min.css") {
        return true;
    }
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| EXTENSIONS.iter().any(|x| x.eq_ignore_ascii_case(ext)))
}

impl IndexHealth {
    #[inline]
    pub fn record_scanned(&mut self, n: usize) {
        self.files_scanned += n;
    }

    #[inline]
    pub fn record_indexed(&mut self) {
        self.files_indexed += 1;
    }

    #[inline]
    pub fn record_oversized(&mut self) {
        self.files_rejected_oversized += 1;
    }

    #[inline]
    pub fn record_guard_rejected(&mut self) {
        self.files_rejected_guard += 1;
    }

    #[inline]
    pub fn record_read_error(&mut self) {
        self.files_read_error += 1;
    }

    #[inline]
    pub fn record_parse_failed(&mut self) {
        self.files_parse_failed += 1;
    }

    /// Takes the calls-layer counters of the graph just reconciled.
    pub fn set_call_stats(&mut self, stats: &crate::contracts::CallStats) {
        self.files_call_facts_capped = stats.files_capped;
        self.call_sites_skipped = stats.sites_skipped;
        self.call_interfaces_overflow = stats.dispatch_overflow;
        self.call_hops_capped = stats.hops_capped;
        self.call_interfaces_unmatched = stats.pairs_capped;
        self.call_files_missing_sites = stats.missing_sites;
        self.call_dispatch_capped = stats.dispatch_capped;
        self.call_dispatch_ignored = stats.dispatch_ignored;
        self.call_dispatch_arg_unresolved = stats.dispatch_arg_unresolved;
        self.call_mark_capped = stats.mark_capped;
        self.call_mark_ignored = stats.mark_ignored;
    }

    /// Takes the number of wildcard hubs the last topic pass cut at the producer cap.
    #[inline]
    pub fn set_wildcards_capped(&mut self, hubs: usize) {
        self.topic_wildcards_capped = hubs;
    }

    #[inline]
    pub fn record_calls_skipped_path(&mut self) {
        self.files_call_facts_skipped_path += 1;
    }

    /// Whether the topic pass dropped links (a wildcard hub hit its producer cap).
    #[inline]
    pub fn topics_truncated(&self) -> bool {
        self.topic_wildcards_capped > 0
    }

    /// One file's SQL counters (`FileIndex::sql_capped`, `FileIndex::sql_unresolved`).
    #[inline]
    pub fn record_sql(&mut self, capped: bool, unresolved: u32) {
        self.files_sql_capped += usize::from(capped);
        self.sql_sites_unresolved += unresolved as usize;
    }

    /// One configuration file's per-file cap.
    #[inline]
    pub fn record_config(&mut self, capped: bool, parse_failed: bool, lossy: bool) {
        self.files_config_capped += usize::from(capped);
        self.files_config_parse_failed += usize::from(parse_failed);
        self.files_config_lossy += usize::from(lossy);
    }

    /// Whether configuration was dropped, misread or only partly read: some `${key}` topics
    /// may stay unresolved or resolve weakly (`doctor` warns).
    #[inline]
    pub fn config_degraded(&self) -> bool {
        self.config_truncated() || self.files_config_parse_failed > 0 || self.files_config_lossy > 0
    }

    /// Whether a configuration cap dropped entries: some `${key}` topics may stay unresolved.
    #[inline]
    pub fn config_truncated(&self) -> bool {
        self.files_config_capped > 0 || self.config_entries_dropped > 0
    }

    /// One file's in-process bus cap (`FileIndex::inproc_capped`).
    #[inline]
    pub fn record_inproc(&mut self, capped: bool) {
        self.files_inproc_capped += usize::from(capped);
    }

    /// One file's declared producer call counters (`FileIndex::declared_capped`,
    /// `FileIndex::declared_unread`).
    #[inline]
    pub fn record_declared(&mut self, capped: bool, unread: u32) {
        self.files_declared_capped += usize::from(capped);
        self.declared_call_sites_unread += unread as usize;
    }

    /// What a report that says "no producer" / "no consumer" must add when topic literals were
    /// refused: `None` when none was.
    pub fn credential_gap_note(&self) -> Option<String> {
        (self.credential_topics_refused > 0).then(|| {
            format!(
                "{} producer / consumer site(s) name their topic with a literal that looks like a credential (a URL with a user or password, a password or token pair, an access token): not registered, never printed, and not proof that a producer or consumer is missing",
                self.credential_topics_refused
            )
        })
    }

    /// What a call trace must add when `[[engines.calls.dispatch]]` rules were cut at their edge
    /// cap or not read at all: a declared hop may be missing. `None` when neither happened.
    pub fn dispatch_gap_note(&self) -> Option<String> {
        let mut parts = Vec::new();
        if self.call_dispatch_capped > 0 {
            parts.push(format!(
                "config-declared dispatch was cut at {} edges for {} rule(s): some declared hops are missing",
                crate::contracts::MAX_DECLARED_EDGES_PER_RULE,
                self.call_dispatch_capped
            ));
        }
        if self.call_dispatch_ignored > 0 {
            parts.push(format!(
                "{} `[[engines.calls.dispatch]]` rule(s) are not read (invalid, or past the {} rule limit; see `mesh-mcp doctor`): their declared hops are missing",
                self.call_dispatch_ignored,
                crate::config::MAX_DISPATCH_RULES
            ));
        }
        if self.call_dispatch_arg_unresolved > 0 {
            parts.push(format!(
                "{} call site(s) of a `callee` + `arg` dispatch rule name no target in that argument (not a dotted identifier or a list of them, or a keyword argument): their declared hops are missing",
                self.call_dispatch_arg_unresolved
            ));
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }

    /// What a call trace must add when `[[engines.calls.mark]]` rules were cut at their callable
    /// cap or not read at all: a declared entry or sink may be missing. `None` when neither happened.
    pub fn mark_gap_note(&self) -> Option<String> {
        let mut parts = Vec::new();
        if self.call_mark_capped > 0 {
            parts.push(format!(
                "config-declared entries and sinks were cut at {} callables for {} rule(s): some are missing",
                crate::contracts::MAX_MARKED_PER_RULE,
                self.call_mark_capped
            ));
        }
        if self.call_mark_ignored > 0 {
            parts.push(format!(
                "{} `[[engines.calls.mark]]` rule(s) are not read (invalid, or past the {} rule limit; see `mesh-mcp doctor`): their entries and sinks are missing",
                self.call_mark_ignored,
                crate::config::MAX_MARK_RULES
            ));
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }

    /// What a report that says "no producer" / "no consumer" must add when a per-file site cap
    /// cut a producer or consumer scan: `None` when none did.
    pub fn site_cap_gap_note(&self) -> Option<String> {
        let cut = self.files_inproc_capped
            + self.files_sql_capped
            + self.files_jvm_brokers_capped
            + self.files_go_brokers_capped
            + self.files_py_brokers_capped
            + self.files_cs_brokers_capped;
        (cut > 0).then(|| {
            format!(
                "{cut} file scan(s) cut by a per-file site cap (in-process, SQL, or a JVM, Go, Python or C# broker reader; see `mesh-mcp doctor`): the sites past the cap are not registered, so a missing producer or consumer may be one of them"
            )
        })
    }

    /// What a report that says "no producer" must add when declared producer calls could not be
    /// read: `None` when none was cut or unreadable.
    pub fn declared_gap_note(&self) -> Option<String> {
        if self.declared_call_sites_unread == 0 && self.files_declared_capped == 0 {
            return None;
        }
        Some(format!(
            "{} declared producer call site(s) could not be read statically ({} file(s) cut by the per-file cap): a missing producer may be one of them",
            self.declared_call_sites_unread, self.files_declared_capped
        ))
    }

    /// Replaces the workspace's Spring Cloud Stream gaps (the table is rebuilt whole).
    pub fn set_scs_stats(&mut self, stats: crate::scs::ScsStats) {
        self.scs = stats;
    }

    /// What a report that says "no producer" or "no consumer" must add when Spring Cloud
    /// Stream bindings could not be read: `None` when all were.
    pub fn scs_gap_note(&self) -> Option<String> {
        if self.scs == crate::scs::ScsStats::default() {
            return None;
        }
        let s = &self.scs;
        Some(format!(
            "Spring Cloud Stream: {} functional bean(s) with no readable binding (several beans, no spring.cloud.function.definition, no destination), {} binding name(s) built at runtime, {} bean(s) with an unreadable name or a too deeply curried type, {} file(s) cut by the per-file cap ({} site(s) dropped, not compared), {} module(s) cut by a cap ({} configuration entr(ies) dropped), {} configuration file(s) not read (size, binary or read error); where entries were dropped or a file not read, bindings with no destination left are unresolved: a missing producer or consumer may be one of them",
            s.beans_unbound,
            s.names_unresolved,
            s.beans_unread,
            s.files_capped,
            s.sites_dropped,
            s.modules_capped,
            s.entries_dropped,
            s.configs_unread
        ))
    }

    /// Whether the declared producer call cap dropped sites.
    #[inline]
    pub fn declared_truncated(&self) -> bool {
        self.files_declared_capped > 0
    }

    /// One file's string-constant cap (`FileIndex::const_capped`).
    #[inline]
    pub fn record_const(&mut self, capped: bool) {
        self.files_const_capped += usize::from(capped);
    }

    /// Whether the string-constant cap dropped members: some enum-member names stay unresolved.
    #[inline]
    pub fn const_truncated(&self) -> bool {
        self.files_const_capped > 0
    }

    /// Whether queue names given as enum members may be unresolved (a cap, or members declared
    /// with different values): `doctor` warns.
    #[inline]
    pub fn const_degraded(&self) -> bool {
        self.files_const_capped > 0 || self.const_members_conflicting > 0
    }

    /// One file's JVM broker site cap (`FileIndex::jvm_brokers_capped`).
    #[inline]
    pub fn record_jvm_brokers(&mut self, capped: bool) {
        self.files_jvm_brokers_capped += usize::from(capped);
    }

    /// Whether the JVM broker site cap dropped events: some broker sites of Java or Kotlin files
    /// are missing.
    #[inline]
    pub fn jvm_brokers_truncated(&self) -> bool {
        self.files_jvm_brokers_capped > 0
    }

    /// One file's Python broker site cap (`FileIndex::py_brokers_capped`).
    #[inline]
    pub fn record_py_brokers(&mut self, capped: bool) {
        self.files_py_brokers_capped += usize::from(capped);
    }

    /// Whether the Python broker site cap dropped events: some broker sites of Python files are
    /// missing.
    #[inline]
    pub fn py_brokers_truncated(&self) -> bool {
        self.files_py_brokers_capped > 0
    }

    /// One file's Go broker site cap (`FileIndex::go_brokers_capped`).
    #[inline]
    pub fn record_go_brokers(&mut self, capped: bool) {
        self.files_go_brokers_capped += usize::from(capped);
    }

    /// Whether the Go broker site cap dropped events: some broker sites of Go files are missing.
    #[inline]
    pub fn go_brokers_truncated(&self) -> bool {
        self.files_go_brokers_capped > 0
    }

    /// One file's C# broker site cap (`FileIndex::cs_brokers_capped`).
    #[inline]
    pub fn record_cs_brokers(&mut self, capped: bool) {
        self.files_cs_brokers_capped += usize::from(capped);
    }

    /// Whether the C# broker site cap dropped events: some broker sites of C# files are missing.
    #[inline]
    pub fn cs_brokers_truncated(&self) -> bool {
        self.files_cs_brokers_capped > 0
    }

    /// Whether the in-process site cap dropped events: some bus sites or schedules are missing.
    #[inline]
    pub fn inproc_truncated(&self) -> bool {
        self.files_inproc_capped > 0
    }

    /// Whether a SQL scan cap dropped events: some outbox / NOTIFY / LISTEN sites are missing.
    #[inline]
    pub fn sql_truncated(&self) -> bool {
        self.files_sql_capped > 0
    }

    /// Whether the calls layer dropped facts (a cap was hit): a call path may be cut.
    #[inline]
    pub fn calls_truncated(&self) -> bool {
        self.files_call_facts_capped > 0
            || self.call_sites_skipped > 0
            || self.call_interfaces_overflow > 0
            || self.call_hops_capped > 0
            || self.call_interfaces_unmatched > 0
            || self.call_files_missing_sites > 0
            || self.call_dispatch_capped > 0
            || self.call_dispatch_ignored > 0
            || self.call_dispatch_arg_unresolved > 0
            || self.call_mark_capped > 0
            || self.call_mark_ignored > 0
    }

    #[inline]
    pub fn record_skipped_non_source(&mut self) {
        self.files_skipped_non_source += 1;
    }

    /// Remembers one rejected file. Call [`Self::normalize_rejected`] once the
    /// pass is done to restore the sorted, deduplicated, bounded invariant.
    pub fn record_rejected_file(&mut self, path: PathBuf, reason: RejectReason, size_bytes: u64) {
        self.record_rejected_file_detail(path, reason, size_bytes, None);
    }

    /// [`Self::record_rejected_file`] with the guard's own measurement.
    pub fn record_rejected_file_detail(
        &mut self,
        path: PathBuf,
        reason: RejectReason,
        size_bytes: u64,
        detail: Option<u64>,
    ) {
        self.rejected.push(RejectedFile {
            path,
            reason,
            size_bytes,
            detail,
        });
    }

    /// Sorts `rejected` by path, keeps the last entry recorded per path, and
    /// applies the [`MAX_REJECTED_FILES`] cap (lowest paths kept, so the kept
    /// set is deterministic whatever order the pool finished in).
    pub fn normalize_rejected(&mut self) {
        // Stable sort: equal paths keep insertion order, so the latest wins below.
        self.rejected.sort_by(|a, b| a.path.cmp(&b.path));
        let mut out: Vec<RejectedFile> = Vec::with_capacity(self.rejected.len());
        for r in self.rejected.drain(..) {
            match out.last_mut() {
                Some(last) if last.path == r.path => *last = r,
                _ => out.push(r),
            }
        }
        // Never accumulated (`+=` here drifted upward without bound over a long-running
        // daemon's life: called on every incremental reload via `replace_rejected`, step
        // 4.1 review) and never simply reassigned either: once a path is truncated off
        // `self.rejected`, it is gone for good, so a later incremental call only ever
        // sees the (already capped) survivors plus this pass's own new rejections — an
        // outright reassignment would silently drop back toward 0 the very next reload
        // even though the originally dropped paths are still out there, still rejected.
        // `max` keeps the high-water mark until the next full rebuild (a fresh
        // `IndexHealth::default()`, see the type's doc) legitimately recomputes it from
        // an unbounded, not-yet-truncated list.
        self.rejected_overflow = self
            .rejected_overflow
            .max(out.len().saturating_sub(MAX_REJECTED_FILES));
        out.truncate(MAX_REJECTED_FILES);
        self.rejected = out;
    }

    /// Incremental reload: every path in `touched` (reprocessed or deleted by
    /// this pass) loses its old entry, and `fresh` — this pass's own rejections
    /// — is added. A file rejected before and valid now disappears; a new
    /// rejection appears. Returns whether the list changed.
    pub fn replace_rejected(&mut self, touched: &HashSet<&Path>, fresh: &[RejectedFile]) -> bool {
        let before = self.rejected.clone();
        self.rejected
            .retain(|r| !touched.contains(r.path.as_path()));
        self.rejected.extend(fresh.iter().cloned());
        self.normalize_rejected();
        self.rejected != before
    }

    /// Rejected files for which `keep` holds (e.g. inside a query's scope), in path order.
    pub fn rejected_matching<'a>(
        &'a self,
        keep: impl Fn(&Path) -> bool + 'a,
    ) -> impl Iterator<Item = &'a RejectedFile> + 'a {
        self.rejected.iter().filter(move |r| keep(&r.path))
    }

    /// The note a search tool appends when files it could not search sit
    /// inside its scope: `None` when there are none. At most
    /// [`NOTE_MAX_FILES`] files and [`NOTE_MAX_BYTES`] bytes; the rest folds
    /// into "and N more". Callers reserve its length *before* laying out their
    /// results, then append it last, whole.
    pub fn scope_note(&self, keep: impl Fn(&Path) -> bool) -> Option<String> {
        let hits: Vec<&RejectedFile> = self.rejected_matching(keep).collect();
        if hits.is_empty() {
            return None;
        }
        let mut note = format!(
            "\n> [!WARNING]\n> **{} file(s) in this scope are not indexed**, so the results above cannot include them. \
             If what you are looking for may live there, read the file directly instead of searching again.\n",
            hits.len()
        );
        // Room kept for the final "and N more" line (and the cap notice).
        const TAIL_RESERVE: usize = 160;
        let mut shown = 0;
        for r in hits.iter().take(NOTE_MAX_FILES) {
            let line = format!("> - `{}`: {}\n", sanitize_path(&r.path), r.describe());
            if note.len() + line.len() + TAIL_RESERVE > NOTE_MAX_BYTES {
                break;
            }
            note.push_str(&line);
            shown += 1;
        }
        let rest = hits.len() - shown;
        if rest > 0 {
            let _ = writeln!(note, "> - …and {rest} more");
        }
        if self.rejected_overflow > 0 {
            let _ = writeln!(
                note,
                "> (The rejected-file list is capped at {MAX_REJECTED_FILES}; more may exist.)"
            );
        }
        Some(note)
    }

    /// Plain-text summary for `mesh-mcp doctor`: counts per reason over the
    /// current rejected list, then its first `max_paths` paths.
    pub fn render_summary(&self, max_paths: usize) -> String {
        let mut out = String::new();
        let total = self.rejected.len() + self.rejected_overflow;
        let _ = writeln!(
            out,
            "{} file(s) scanned, {} indexed, {total} not indexed",
            self.files_scanned, self.files_indexed
        );
        if self.files_skipped_non_source > 0 {
            let _ = writeln!(
                out,
                "    ({} non-source file(s) skipped silently: images, fonts, archives, office documents, PDFs, lockfiles, bundles)",
                self.files_skipped_non_source
            );
        }
        for reason in RejectReason::ALL {
            let n = self.rejected.iter().filter(|r| r.reason == reason).count();
            if n > 0 {
                let _ = writeln!(out, "    {}: {n}", reason.label());
            }
        }
        if self.dir_symlinks_not_followed > 0 {
            let _ = writeln!(
                out,
                "    {} directory symlink(s) not followed (cycle or outside root; also a target \
                 already walked, or past the depth budget or the cap of {} followed links)",
                self.dir_symlinks_not_followed,
                crate::crawler::MAX_FOLLOWED_DIR_SYMLINKS
            );
        }
        if self.dirs_at_depth_limit > 0 {
            let _ = writeln!(
                out,
                "    Crawl depth limit ({}) reached under {} director(ies), files below were not read, e.g. {}; raise [workspace] crawl_max_depth",
                self.crawl_depth_limit,
                self.dirs_at_depth_limit,
                self.dirs_at_depth_limit_sample.join(", ")
            );
        }
        if self.files_call_facts_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) with call facts capped (calls layer: some methods or call sites \
                 dropped, a call path through them may be cut)",
                self.files_call_facts_capped
            );
        }
        if self.call_sites_skipped > 0 {
            let _ = writeln!(
                out,
                "    {} call site(s) not resolved past the calls layer's limit of {} per graph",
                self.call_sites_skipped,
                crate::contracts::MAX_DERIVED_CALL_SITES
            );
        }
        if self.call_interfaces_overflow > 0 {
            let _ = writeln!(
                out,
                "    {} Go interface(s) with more than {} implementations (calls layer: calls \
                 through them are not resolved)",
                self.call_interfaces_overflow,
                crate::contracts::MAX_STRUCTURAL_IMPLS
            );
        }
        if self.call_hops_capped > 0 {
            let _ = writeln!(
                out,
                "    {} base-class / embedding / re-export lookup(s) cut at {} hops (calls layer: \
                 calls through such a chain are not resolved)",
                self.call_hops_capped,
                crate::contracts::MAX_TYPE_HOPS
            );
        }
        if self.call_interfaces_unmatched > 0 {
            let _ = writeln!(
                out,
                "    {} Go interface(s) not matched against struct types past {} candidate pairs \
                 per repository (calls layer: calls through them are not resolved)",
                self.call_interfaces_unmatched,
                crate::contracts::MAX_STRUCTURAL_PAIRS
            );
        }
        if self.topic_wildcards_capped > 0 {
            let _ = writeln!(
                out,
                "    {} wildcard subscription hub(s) hear only the first {} matching producers each \
                 (topics: a subscription may be linked to fewer producers than match it)",
                self.topic_wildcards_capped,
                crate::contracts::MAX_WILDCARD_PRODUCERS
            );
        }
        if self.call_files_missing_sites > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) on a call path without call sites (calls layer: their calls are \
                 not resolved; the file no longer reads or parses)",
                self.call_files_missing_sites
            );
        }
        if self.call_dispatch_capped > 0 {
            let _ = writeln!(
                out,
                "    {} `[[engines.calls.dispatch]]` rule(s) cut at {} declared edges each (calls layer: \
                 the declared calls past the cap are missing; narrow the rule)",
                self.call_dispatch_capped,
                crate::contracts::MAX_DECLARED_EDGES_PER_RULE
            );
        }
        if self.call_dispatch_ignored > 0 {
            let _ = writeln!(
                out,
                "    {} `[[engines.calls.dispatch]]` rule(s) not read (invalid, or past the {} rule limit; \
                 see `mesh-mcp doctor`): their declared calls are missing",
                self.call_dispatch_ignored,
                crate::config::MAX_DISPATCH_RULES
            );
        }
        if self.call_dispatch_arg_unresolved > 0 {
            let _ = writeln!(
                out,
                "    {} call site(s) of a `callee` + `arg` dispatch rule name no target in that argument \
                 (not a dotted identifier or a list of them, or a keyword argument): their declared calls \
                 are missing",
                self.call_dispatch_arg_unresolved
            );
        }
        if self.call_mark_capped > 0 {
            let _ = writeln!(
                out,
                "    {} `[[engines.calls.mark]]` rule(s) cut at {} callables each (calls layer: \
                 the entries or sinks past the cap are missing; narrow the rule)",
                self.call_mark_capped,
                crate::contracts::MAX_MARKED_PER_RULE
            );
        }
        if self.call_mark_ignored > 0 {
            let _ = writeln!(
                out,
                "    {} `[[engines.calls.mark]]` rule(s) not read (invalid, or past the {} rule limit; \
                 see `mesh-mcp doctor`): their entries and sinks are missing",
                self.call_mark_ignored,
                crate::config::MAX_MARK_RULES
            );
        }
        if self.files_call_facts_skipped_path > 0 {
            let _ = writeln!(
                out,
                "    ({} Java / Go / Python file(s) carry no call facts by path: test code, generated \
                 code, testing/ fixtures/ gen/ generated/ directories)",
                self.files_call_facts_skipped_path
            );
        }
        if self.files_sql_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by a SQL scan cap (sites per file, VALUES rows, SQL literals or \
                 tokens; docs/parser-support.md, section 3.4): some outbox / NOTIFY / LISTEN events \
                 are not registered",
                self.files_sql_capped
            );
        }
        if self.files_inproc_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by the in-process bus site cap (NestJS EventEmitter2 / CQRS, Spring \
                 events, schedules; docs/parser-support.md, section 3.5): the sites past the cap are \
                 not registered",
                self.files_inproc_capped
            );
        }
        if self.files_const_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) with more string constants or enum imports than the per-file cap (enum \
                 members, `as const` keys; docs/parser-support.md, section 3.8): a queue named by a \
                 member past the cap keeps its qualified member key instead of its value",
                self.files_const_capped
            );
        }
        if self.const_members_conflicting > 0 {
            let _ = writeln!(
                out,
                "    {} enum member(s) a queue site cannot choose between, the declarations its \
                 import can mean giving different values (docs/parser-support.md, section 3.8): the \
                 site resolves to neither and keeps its qualified member key",
                self.const_members_conflicting
            );
        }
        if self.files_jvm_brokers_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by the JVM broker site cap (Java RabbitMQ / JMS / SQS / SNS / Redis / \
                 NATS / Pub/Sub, Java and Kotlin Kafka Streams, Java Kafka dead-letter destinations; \
                 docs/parser-support.md, section 3.7): the sites past the cap are not registered",
                self.files_jvm_brokers_capped
            );
        }
        if self.files_py_brokers_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by the Python broker site cap (RabbitMQ / Redis / NATS / SQS / SNS / \
                 Pub/Sub; docs/parser-support.md, section 3.10): the sites past the cap are not \
                 registered",
                self.files_py_brokers_capped
            );
        }
        if self.files_go_brokers_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by the Go broker site cap (Go RabbitMQ / NATS / Redis / SQS / SNS / \
                 Pub/Sub; docs/parser-support.md, section 3.9): the sites past the cap are not \
                 registered",
                self.files_go_brokers_capped
            );
        }
        if self.files_cs_brokers_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by the C# broker site cap (MassTransit / NServiceBus / MediatR / Azure Service \
                 Bus; docs/parser-support.md, section 3.12): the sites past the cap are not \
                 registered",
                self.files_cs_brokers_capped
            );
        }
        if self.files_declared_capped > 0 {
            let _ = writeln!(
                out,
                "    {} file(s) cut by the declared producer call cap (`[[engines.contracts.producer_calls]]`; \
                 docs/parser-support.md, section 3.11): the sites past the cap are not registered",
                self.files_declared_capped
            );
        }
        if self.declared_call_sites_unread > 0 {
            let _ = writeln!(
                out,
                "    ({} declared producer call(s) whose topic or queue is not a static name (a parameter, \
                 a lookup table) or was refused as secret-shaped: no producer registered for them, which \
                 does not say none exists)",
                self.declared_call_sites_unread
            );
        }
        if let Some(note) = self.credential_gap_note() {
            let _ = writeln!(out, "    ({note})");
        }
        if self.sql_sites_unresolved > 0 {
            let _ = writeln!(
                out,
                "    ({} SQL outbox insert(s) / pg_notify call(s) with a key that is not a static \
                 literal: not registered, no key is guessed)",
                self.sql_sites_unresolved
            );
        }
        if self.config_truncated() {
            let _ = writeln!(
                out,
                "    {} configuration file(s) over the per-file entry cap and {} entries over the \
                 workspace cap (docs/parser-support.md, config-driven topics): some ${{key}} topics \
                 may stay unresolved",
                self.files_config_capped, self.config_entries_dropped
            );
        }
        if self.files_config_parse_failed > 0 {
            let _ = writeln!(
                out,
                "    {} configuration file(s) did not parse (invalid yaml, a duplicate key, a Helm \
                 template): they contribute nothing, and a profile file next to one is read as weak",
                self.files_config_parse_failed
            );
        }
        if self.files_config_lossy > 0 {
            let _ = writeln!(
                out,
                "    {} configuration file(s) are not valid UTF-8: read with the invalid bytes \
                 replaced, the lines that held them are lost",
                self.files_config_lossy
            );
        }
        if let Some(note) = self.scs_gap_note() {
            let _ = writeln!(out, "    {note}");
        }
        if self.config_topics_unresolved > 0 {
            let _ = writeln!(
                out,
                "    ({} ${{key}} topic(s) no configuration file resolves: kept under their \
                 placeholder name, never guessed)",
                self.config_topics_unresolved
            );
            let skipped = self
                .rejected
                .iter()
                .filter(|r| crate::config_values::is_config_path(&r.path))
                .count();
            if skipped > 0 {
                let _ = writeln!(
                    out,
                    "    ({skipped} configuration file(s) were not indexed (listed below): a \
                     placeholder may be unresolved only because its file was skipped)"
                );
            }
        }
        if self.rejected_overflow > 0 {
            // The breakdown above only covers the capped `rejected` list (step 4.1
            // review): say so here, or it reads as a per-reason total that silently
            // falls `rejected_overflow` short of the total line above it.
            let _ = writeln!(
                out,
                "    (+{} more not indexed, beyond the {MAX_REJECTED_FILES}-entry list \
                 and not broken down by reason above)",
                self.rejected_overflow
            );
        }
        for r in self.rejected.iter().take(max_paths) {
            let _ = writeln!(out, "    - {} ({})", r.path.display(), r.describe());
        }
        if self.rejected.len() > max_paths {
            let _ = writeln!(out, "    - …and {} more", self.rejected.len() - max_paths);
        }
        out
    }

    /// Adds `other`'s counts onto `self` — used to fold one reload pass's
    /// outcomes onto the snapshot's carried-over health.
    pub fn merge(&mut self, other: &IndexHealth) {
        self.files_scanned += other.files_scanned;
        self.files_indexed += other.files_indexed;
        self.files_rejected_oversized += other.files_rejected_oversized;
        self.files_rejected_guard += other.files_rejected_guard;
        self.files_read_error += other.files_read_error;
        self.files_parse_failed += other.files_parse_failed;
        self.files_call_facts_skipped_path += other.files_call_facts_skipped_path;
        self.files_sql_capped += other.files_sql_capped;
        self.sql_sites_unresolved += other.sql_sites_unresolved;
        self.files_config_capped += other.files_config_capped;
        self.files_config_parse_failed += other.files_config_parse_failed;
        self.files_config_lossy += other.files_config_lossy;
        self.files_inproc_capped += other.files_inproc_capped;
        self.files_const_capped += other.files_const_capped;
        self.files_declared_capped += other.files_declared_capped;
        self.declared_call_sites_unread += other.declared_call_sites_unread;
        self.credential_topics_refused += other.credential_topics_refused;
        self.files_jvm_brokers_capped += other.files_jvm_brokers_capped;
        self.files_py_brokers_capped += other.files_py_brokers_capped;
        self.files_go_brokers_capped += other.files_go_brokers_capped;
        self.files_cs_brokers_capped += other.files_cs_brokers_capped;
        self.files_skipped_non_source += other.files_skipped_non_source;
        // The calls-layer counters are the graph's, set after the reconcile.
    }

    #[inline]
    pub fn total_rejected(&self) -> usize {
        self.files_rejected_oversized + self.files_rejected_guard + self.files_read_error
    }

    /// `false` means at least one file is indexed with facts the indexer
    /// couldn't actually produce (a real parse failure) or couldn't even read.
    /// A file rejected by a size/lexical guard is an intentional, logged
    /// policy decision, not a failure, so it does not affect this.
    #[inline]
    pub fn is_healthy(&self) -> bool {
        self.files_parse_failed == 0 && self.files_read_error == 0
    }
}

/// A path shown inside inline code on one Markdown line: no newline, no backtick.
fn sanitize_path(path: &Path) -> String {
    path.to_string_lossy()
        .replace(['\n', '\r'], " ")
        .replace('`', "'")
}

fn human_size(bytes: u64) -> String {
    if bytes >= 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    } else if bytes >= 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_mark_gap_note_names_a_cut_and_an_ignored_rule() {
        let mut h = IndexHealth::default();
        assert_eq!(h.mark_gap_note(), None);
        h.call_mark_capped = 2;
        assert_eq!(
            h.mark_gap_note().as_deref(),
            Some("config-declared entries and sinks were cut at 20000 callables for 2 rule(s): some are missing")
        );
        h.call_mark_capped = 0;
        h.call_mark_ignored = 3;
        assert_eq!(
            h.mark_gap_note().as_deref(),
            Some("3 `[[engines.calls.mark]]` rule(s) are not read (invalid, or past the 64 rule limit; see `mesh-mcp doctor`): their entries and sinks are missing")
        );
        assert!(h.calls_truncated());
    }

    #[test]
    fn the_dispatch_gap_note_names_a_cut_and_an_ignored_rule() {
        let mut h = IndexHealth::default();
        assert_eq!(h.dispatch_gap_note(), None);
        h.call_dispatch_capped = 2;
        assert_eq!(
            h.dispatch_gap_note().as_deref(),
            Some("config-declared dispatch was cut at 20000 edges for 2 rule(s): some declared hops are missing")
        );
        h.call_dispatch_capped = 0;
        h.call_dispatch_ignored = 3;
        assert_eq!(
            h.dispatch_gap_note().as_deref(),
            Some("3 `[[engines.calls.dispatch]]` rule(s) are not read (invalid, or past the 64 rule limit; see `mesh-mcp doctor`): their declared hops are missing")
        );
        h.call_dispatch_ignored = 0;
        h.call_dispatch_arg_unresolved = 4;
        assert_eq!(
            h.dispatch_gap_note().as_deref(),
            Some("4 call site(s) of a `callee` + `arg` dispatch rule name no target in that argument (not a dotted identifier or a list of them, or a keyword argument): their declared hops are missing")
        );
        assert!(h.calls_truncated());
    }

    #[test]
    fn non_source_covers_assets_and_lockfiles_only() {
        for p in [
            "a/yarn.lock",
            "a/logo.PNG",
            "a/font.woff2",
            "a/app.min.js",
            "a/bundle.js.map",
            "go.sum",
            "docs/spec.DOCX",
            "docs/budget.xlsx",
            "docs/deck.pptx",
            "docs/paper.pdf",
            "dist/backup.rar",
        ] {
            assert!(is_non_source(Path::new(p)), "{p}");
        }
        for p in [
            "a/main.ts",
            "a/App.tsx",
            "README.md",
            "a/data.json",
            "a/notes",
            "a/x.lock.ts",
        ] {
            assert!(!is_non_source(Path::new(p)), "{p}");
        }
    }

    #[test]
    fn rejected_files_describe_the_single_guard_that_fired() {
        let f = |reason, size, detail| RejectedFile {
            path: PathBuf::from("/r/x"),
            reason,
            size_bytes: size,
            detail,
        };
        assert_eq!(
            f(RejectReason::Binary, 10, None).describe(),
            "binary (null byte)"
        );
        assert_eq!(
            f(RejectReason::LongLine, 5000, Some(4200)).describe(),
            "long line (longest 4.1 KB)"
        );
        assert_eq!(
            f(RejectReason::DeepNesting, 10, Some(80)).describe(),
            "deep nesting (depth 80)"
        );
        assert!(f(RejectReason::Oversized, 600_000, None)
            .describe()
            .starts_with("oversized, "));
        // The old combined label is gone from every summary line.
        let mut h = IndexHealth::default();
        h.record_rejected_file_detail("/r/a.js".into(), RejectReason::LongLine, 9000, Some(8000));
        h.normalize_rejected();
        let summary = h.render_summary(10);
        assert!(summary.contains("long line: 1"), "{summary}");
        assert!(!summary.contains("binary/long line"), "{summary}");
    }

    #[test]
    fn merge_adds_every_field() {
        let mut a = IndexHealth {
            files_scanned: 10,
            files_indexed: 8,
            files_rejected_oversized: 1,
            files_rejected_guard: 1,
            files_read_error: 0,
            files_parse_failed: 0,
            ..Default::default()
        };
        let b = IndexHealth {
            files_scanned: 3,
            files_indexed: 1,
            files_rejected_oversized: 0,
            files_rejected_guard: 0,
            files_read_error: 1,
            files_parse_failed: 1,
            files_skipped_non_source: 2,
            ..Default::default()
        };
        a.merge(&b);
        assert_eq!(a.files_skipped_non_source, 2);
        assert_eq!(a.files_scanned, 13);
        assert_eq!(a.files_indexed, 9);
        assert_eq!(a.files_rejected_oversized, 1);
        assert_eq!(a.files_rejected_guard, 1);
        assert_eq!(a.files_read_error, 1);
        assert_eq!(a.files_parse_failed, 1);
    }

    #[test]
    fn healthy_iff_no_parse_or_read_failures() {
        let mut h = IndexHealth::default();
        assert!(h.is_healthy());
        h.record_oversized();
        h.record_guard_rejected();
        assert!(h.is_healthy(), "guard rejections are policy, not failure");
        h.record_read_error();
        assert!(!h.is_healthy());

        let mut h2 = IndexHealth::default();
        h2.record_parse_failed();
        assert!(!h2.is_healthy());
    }

    fn rej(path: &str, reason: RejectReason, size: u64) -> RejectedFile {
        RejectedFile {
            path: PathBuf::from(path),
            reason,
            size_bytes: size,
            detail: None,
        }
    }

    #[test]
    fn rejected_list_is_sorted_deduplicated_and_capped() {
        let mut h = IndexHealth::default();
        h.record_rejected_file("/r/b.ts".into(), RejectReason::Oversized, 1);
        h.record_rejected_file("/r/a.ts".into(), RejectReason::Binary, 2);
        h.record_rejected_file("/r/b.ts".into(), RejectReason::ParseFailed, 3);
        h.normalize_rejected();
        assert_eq!(
            h.rejected,
            vec![
                rej("/r/a.ts", RejectReason::Binary, 2),
                rej("/r/b.ts", RejectReason::ParseFailed, 3)
            ]
        );

        let mut big = IndexHealth::default();
        for i in (0..MAX_REJECTED_FILES + 5).rev() {
            big.record_rejected_file(format!("/r/{i:06}").into(), RejectReason::Oversized, 1);
        }
        big.normalize_rejected();
        assert_eq!(big.rejected.len(), MAX_REJECTED_FILES);
        assert_eq!(big.rejected_overflow, 5);
        assert_eq!(big.rejected[0].path, PathBuf::from("/r/000000"));
    }

    /// Regression: `rejected_overflow` must not accumulate
    /// across every reload that ever pushed the list past the cap — the
    /// original `+=` did, since `normalize_rejected` runs on every
    /// `replace_rejected` call (one per incremental reload), drifting upward
    /// without bound over a long-running daemon's life. It must also not fall
    /// back to 0 on the very next incremental reload just because the paths
    /// that overflowed the cap were already truncated off `self.rejected` (and
    /// so invisible to a plain recomputation) — a naive fresh reassignment
    /// does exactly that.
    #[test]
    fn rejected_overflow_reflects_the_current_excess_not_a_running_total() {
        let mut h = IndexHealth::default();
        for i in 0..MAX_REJECTED_FILES + 3 {
            h.record_rejected_file(format!("/r/{i:06}").into(), RejectReason::Oversized, 1);
        }
        h.normalize_rejected();
        assert_eq!(h.rejected_overflow, 3);

        // Further incremental reloads that touch none of the over-cap files (a
        // realistic pass over an unrelated part of the tree) must not add to the
        // overflow already reported: it is still exactly 3 over, not 6, not 9.
        let touched: HashSet<&Path> = HashSet::new();
        for _ in 0..3 {
            h.replace_rejected(&touched, &[]);
            assert_eq!(
                h.rejected_overflow, 3,
                "overflow must not accumulate across repeated reloads"
            );
        }
    }

    #[test]
    fn replace_rejected_drops_fixed_files_and_adds_new_ones() {
        let mut h = IndexHealth::default();
        h.record_rejected_file("/r/fixed.ts".into(), RejectReason::Oversized, 500_000);
        h.record_rejected_file("/r/untouched.ts".into(), RejectReason::Binary, 10);
        h.normalize_rejected();
        let fixed = PathBuf::from("/r/fixed.ts");
        let new = PathBuf::from("/r/new.ts");
        let touched: HashSet<&Path> = [fixed.as_path(), new.as_path()].into_iter().collect();
        let fresh = [rej("/r/new.ts", RejectReason::Oversized, 600_000)];
        assert!(h.replace_rejected(&touched, &fresh));
        let paths: Vec<_> = h.rejected.iter().map(|r| r.path.clone()).collect();
        assert_eq!(paths, vec![new.clone(), PathBuf::from("/r/untouched.ts")]);
        assert!(
            !h.replace_rejected(&touched, &fresh),
            "same outcome: unchanged"
        );
    }

    #[test]
    fn scope_note_filters_and_stays_under_2kb() {
        let mut h = IndexHealth::default();
        for i in 0..50 {
            let long = "x".repeat(120);
            h.record_rejected_file(
                format!("/in/{long}{i:02}.ts").into(),
                RejectReason::Oversized,
                450 * 1024,
            );
        }
        h.record_rejected_file("/out/a.ts".into(), RejectReason::Binary, 5);
        h.normalize_rejected();
        let note = h.scope_note(|p| p.starts_with("/in")).expect("note");
        assert!(note.len() <= NOTE_MAX_BYTES, "{}", note.len());
        assert!(!note.contains("/out/"), "{note}");
        assert!(note.contains("450.0 KB") && note.contains("more"), "{note}");
        assert!(note.contains("read the file directly"), "{note}");
        assert!(h.scope_note(|p| p.starts_with("/none")).is_none());

        let few = h.scope_note(|p| p.starts_with("/out")).expect("note");
        assert!(
            few.contains("`/out/a.ts`") && !few.contains("more"),
            "{few}"
        );
    }
}
