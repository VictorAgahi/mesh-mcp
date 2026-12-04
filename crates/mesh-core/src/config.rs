use crate::types::CompactStr;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("Failed to parse TOML configuration: {0}")]
    ParseError(#[from] toml::de::Error),

    #[error("Failed to read configuration file at {0}: {1}")]
    IoError(PathBuf, #[source] std::io::Error),

    #[error("Environment variable expansion failed: {0}")]
    EnvExpansionFailed(String),

    #[error("Invalid regex in [[{0}]] `{1}`: {2}")]
    InvalidRegex(&'static str, String, String),

    #[error("Invalid file_pattern in [[{0}]] `{1}`: {2}")]
    InvalidFilePattern(&'static str, String, &'static str),

    #[error("Invalid topic in [[engines.contracts.patterns]] `{0}`: {1}")]
    InvalidPatternTopic(String, &'static str),

    #[error("Invalid glob pattern '{0}': {1}")]
    GlobPatternError(String, String),

    #[error("Glob path resolution error: {0}")]
    GlobPathError(String),

    #[error("Invalid root path '{0}': {1}")]
    InvalidRootPath(String, #[source] std::io::Error),

    #[error("Prohibited root directory rejected: '{0}'")]
    ProhibitedRootConfigured(String),

    #[error("No valid root directories configured or resolved")]
    NoValidRootsConfigured,
}

/// Helper function to strip `${workspace_root}/` or `${WORKSPACE_ROOT}/` prefixes from path/glob patterns.
pub fn strip_workspace_root_prefix(pattern: &str) -> String {
    let pat = pattern.trim();
    if pat.contains("${workspace_root}") || pat.contains("${WORKSPACE_ROOT}") {
        pat.replace("${workspace_root}/", "")
            .replace("${workspace_root}", "")
            .replace("${WORKSPACE_ROOT}/", "")
            .replace("${WORKSPACE_ROOT}", "")
    } else {
        pat.to_string()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub workspace: WorkspaceConfig,
    #[serde(default)]
    pub engines: EnginesConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub coverage: CoverageConfig,
}

/// `[coverage]`: read only by `mesh-mcp coverage`, never by the index.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoverageConfig {
    /// Candidate publish / consume sites an agent has read and judged not to be a message
    /// site. Listed with their reason in the `coverage` output, never dropped silently.
    #[serde(default)]
    pub ignore: Vec<CoverageIgnore>,
    /// Extra candidate rows for this codebase's own event API (`emitDomain(`, a hook manager,
    /// a queue wrapper). They only add to the denominator and are listed with their counts.
    #[serde(default)]
    pub candidates: Vec<CoverageCandidate>,
    /// Candidates an agent has judged not to be message sites, by rule instead of by line.
    /// Printed with the number of candidates each removed.
    #[serde(default)]
    pub ignore_rule: Vec<CoverageIgnoreRule>,
}

/// One `[[coverage.candidates]]` entry: every source line the regex matches (after comments and
/// string contents are blanked) is a candidate, in the files its `file_pattern` selects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoverageCandidate {
    pub regex: String,
    #[serde(default)]
    pub file_pattern: Option<String>,
    /// Why this call is a message site (required: it is printed with the row).
    pub reason: String,
}

/// One `[[coverage.ignore_rule]]` entry: a candidate whose printed text the regex matches (in the
/// files its `file_pattern` selects) is not counted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoverageIgnoreRule {
    pub regex: String,
    #[serde(default)]
    pub file_pattern: Option<String>,
    /// Why these are not message sites (required: it is printed with the count).
    pub reason: String,
}

/// One `[[coverage.ignore]]` entry: the candidate at `path:line` is not a message site.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoverageIgnore {
    /// Path as `mesh-mcp coverage` prints it: relative to the workspace root (`workspace_root`,
    /// the config's directory by default), `/` separators.
    pub path: String,
    pub line: usize,
    /// The candidate's text as `coverage` prints it (trimmed). When given and the line no longer
    /// reads like this, the entry is reported stale and ignores nothing: a code shift must not
    /// silently ignore another call.
    #[serde(default)]
    pub text: Option<String>,
    /// Why this is not a message site (required: it is printed with the entry).
    pub reason: String,
}

/// `[cache]`: the per-workspace persistent index cache
/// (`~/.cache/mesh-mcp/workspaces/<workspace_id>/index-cache.db`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    /// Quota for this workspace's cache database (file + WAL), in MiB. Checked on open and
    /// after every scan that wrote more than 100 entries; over quota, least recently used
    /// entries are evicted down to 80 % of it. `0` is treated as 1.
    #[serde(default = "default_cache_max_size_mb")]
    pub max_size_mb: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            max_size_mb: default_cache_max_size_mb(),
        }
    }
}

fn default_cache_max_size_mb() -> u64 {
    crate::index_cache::DEFAULT_MAX_SIZE_MB
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceConfig {
    pub name: String,
    #[serde(default = "default_version")]
    pub version: String,
    #[serde(default = "default_workspace_root")]
    pub workspace_root: String,
    pub roots: Vec<String>,
    #[serde(
        default = "default_exclude_patterns",
        deserialize_with = "explicit_exclude_patterns"
    )]
    pub exclude_patterns: Vec<String>,
    #[serde(default)]
    pub mount_aliases: HashMap<String, String>,
    /// Global HTTP route prefix (`"/api/v1"`, as set by a framework's
    /// `setGlobalPrefix`, or a URI version such as `/v1`), prepended when
    /// `smart_search`, `analyze_impact` and `visualize_mesh` display routes, and
    /// accepted with or without when matching by those tools and `trace_flow`
    /// (which prints routes as declared). Never detected from source.
    #[serde(default)]
    pub http_prefix: Option<String>,
    /// Per-root override of [`Self::http_prefix`], for a workspace whose roots
    /// do not share one gateway prefix (a shared npm-packages root next to the
    /// API gateway). Keyed by root directory name (`"api-gateway"`), by the
    /// root's path relative to the workspace root, or by a glob on either
    /// (`"services/*"`). A route whose file lives under a listed root is shown
    /// with that root's prefix; roots not listed keep `http_prefix`. Never
    /// detected from source.
    #[serde(default)]
    pub http_prefixes: HashMap<String, String>,
    /// `workspace_root` expanded and canonicalized against the config file's
    /// directory by [`Config::resolve_workspace_root`]. Relative tool scopes are
    /// anchored here instead of on the process CWD, which an IDE-spawned server
    /// does not control (often `~`). `None` until resolved (e.g. configs built
    /// from a string in tests), in which case scopes keep CWD semantics.
    #[serde(skip)]
    pub resolved_workspace_root: Option<PathBuf>,
    /// How many directory levels below a root every crawl reads (the index scan, the watcher's
    /// watch plan, `doctor`). Absent: [`DEFAULT_CRAWL_MAX_DEPTH`]. A file deeper than this is
    /// never read, and `doctor` says how many directories sit at the limit. Valid range
    /// [`MIN_CRAWL_MAX_DEPTH`]..=[`MAX_CRAWL_MAX_DEPTH`]; anything else is a config error.
    #[serde(default, deserialize_with = "valid_crawl_max_depth")]
    pub crawl_max_depth: Option<usize>,
}

/// Levels below a root read when `crawl_max_depth` is absent (it was a hard-coded 10 before).
pub const DEFAULT_CRAWL_MAX_DEPTH: usize = 24;
/// Smallest accepted `crawl_max_depth`.
pub const MIN_CRAWL_MAX_DEPTH: usize = 1;
/// Largest accepted `crawl_max_depth`.
pub const MAX_CRAWL_MAX_DEPTH: usize = 64;

impl WorkspaceConfig {
    /// The one crawl depth every walk of this workspace uses. Clamped so a config built in code
    /// (which never went through the parser's range check) cannot ask for 0 or an absurd depth.
    pub fn crawl_depth(&self) -> usize {
        self.crawl_max_depth
            .unwrap_or(DEFAULT_CRAWL_MAX_DEPTH)
            .clamp(MIN_CRAWL_MAX_DEPTH, MAX_CRAWL_MAX_DEPTH)
    }
}

fn valid_crawl_max_depth<'de, D>(deserializer: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let depth = Option::<usize>::deserialize(deserializer)?;
    if let Some(d) = depth {
        if !(MIN_CRAWL_MAX_DEPTH..=MAX_CRAWL_MAX_DEPTH).contains(&d) {
            return Err(serde::de::Error::custom(format!(
                "crawl_max_depth = {d} is out of range: expected {MIN_CRAWL_MAX_DEPTH} to {MAX_CRAWL_MAX_DEPTH}"
            )));
        }
    }
    Ok(depth)
}

fn default_version() -> String {
    "2.9.0".to_string()
}

fn default_workspace_root() -> String {
    ".".to_string()
}

/// The patterns an operator wrote (this runs only when `exclude_patterns` is present in the
/// file; an absent key takes [`default_exclude_patterns`]). The built-in dotenv pattern is
/// the one string the crawler lets `.env.example`-style templates through (ticket T6), so an
/// operator who writes it themselves gets the equivalent spelling `.env*`: same files
/// excluded, no carve-out.
fn explicit_exclude_patterns<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let mut patterns = Vec::<String>::deserialize(deserializer)?;
    for p in &mut patterns {
        if p == crate::crawler::DEFAULT_ENV_PATTERN {
            *p = ".env*".to_string();
        }
    }
    Ok(patterns)
}

/// The secret-related defaults an explicit `exclude_patterns` (which replaces the default list)
/// no longer holds, by the name the guide gives them. Empty for the default list.
pub fn missing_secret_excludes(patterns: &[String]) -> Vec<&'static str> {
    [
        (".env", ".env*"),
        (".pem", "*.pem"),
        (".key", "*.key"),
        ("id_rsa", "id_rsa*"),
        ("secrets", "secrets/"),
    ]
    .into_iter()
    .filter(|(token, _)| !patterns.iter().any(|p| p.contains(token)))
    .map(|(_, name)| name)
    .collect()
}

fn default_exclude_patterns() -> Vec<String> {
    vec![
        "**/.env*".to_string(),
        "**/secrets/**".to_string(),
        "**/*.pem".to_string(),
        "**/*.key".to_string(),
        "**/id_rsa*".to_string(),
        "**/id_ed25519*".to_string(),
        "**/id_ecdsa*".to_string(),
        "**/.npmrc".to_string(),
        "**/.pypirc".to_string(),
        "**/.dockercfg".to_string(),
        "**/.docker/**".to_string(),
        "**/.kube/**".to_string(),
        "**/*.jks".to_string(),
        "**/*.p12".to_string(),
        "**/*.pfx".to_string(),
        "**/*.keystore".to_string(),
        "**/node_modules/**".to_string(),
        "**/target/**".to_string(),
        "**/build/**".to_string(),
        "**/.venv/**".to_string(),
        "**/.git/**".to_string(),
    ]
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnginesConfig {
    #[serde(default)]
    pub docs: Option<DocsConfig>,
    #[serde(default)]
    pub contracts: Option<ContractsConfig>,
    #[serde(default)]
    pub policy: Option<PolicyConfig>,
    /// `[[engines.calls.dispatch]]`: call edges the project declares where the code dispatches
    /// dynamically (9.0 T93).
    #[serde(default)]
    pub calls: Option<CallsConfig>,
}

/// `[engines.calls]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallsConfig {
    #[serde(default)]
    pub dispatch: Vec<DispatchRule>,
    /// `[[engines.calls.mark]]`: callables the project declares as entry points or effects (9.0 T94).
    #[serde(default)]
    pub mark: Vec<MarkRule>,
}

/// The most `[[engines.calls.dispatch]]` rules read; the rest are ignored (`doctor` warns).
pub const MAX_DISPATCH_RULES: usize = 64;

/// The most `[[engines.calls.mark]]` rules read; the rest are ignored (`doctor` warns).
pub const MAX_MARK_RULES: usize = 64;

/// What a `[[engines.calls.mark]]` rule makes of the callables it selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarkRole {
    /// Starts a call chain, like a consumer or a route (the calls layer keeps what it reaches).
    Entry,
    /// Ends a call chain, like a publish (the calls layer keeps the paths that reach it).
    Sink,
}

/// One declared entry point or effect (9.0 T94). `label` is the short word printed in answers
/// (`[declared entry: <label>]`), `reason` is for `doctor`. At least one selector is required and
/// every selector given must match: `extends` (a subclass of that type, transitive), `method`
/// (glob on the method name, the callable must have an owner), `path` (glob on the file path,
/// comma lists and one level of braces), `name` (glob on the callable name, `Owner.name` when it
/// holds a dot). `display` (`{owner}` or `{owner}.{method}`) renames the callable in answers and
/// is what `trace_flow` accepts as its target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkRule {
    pub role: MarkRole,
    pub label: String,
    pub reason: String,
    #[serde(default)]
    pub extends: Option<String>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub display: Option<String>,
}

/// One declared dispatch shape. Three forms, told apart by their keys; `reason` is required and
/// is printed on every hop the rule creates (`[declared: <reason>]`):
/// - `receiver = "registry"`, `to = "HookRegistry.{callee}"`: a call `registry.m(..)` on a local
///   or parameter of that name reaches method `m` of class `HookRegistry`.
/// - `caller = "HookRegistry.*"`, `to = "BaseHook+.{caller}"`: each callable matching `caller`
///   reaches the same-named method of every (transitive) subclass of `BaseHook`.
/// - `caller = "fire_*"`, `to = "Handlers.on_*"`: each callable matching `caller` reaches every
///   method matching `to` (an over-approximation: every caller to every target).
/// - `callee = "fire_event*"`, `arg = 2`, `to = "Handlers.{arg}"`: the caller of each call site
///   whose callee matches reaches `Handlers.<m>`, `<m>` being the lowercased last segment of each
///   dotted identifier in positional argument 2 (`Events.ORDER_PAID` gives `order_paid`; a list
///   `[A.X, A.Y]` gives one per element). `{arg}` may carry a prefix or suffix
///   (`Handlers.on_{arg}`). An argument that is not a (list of) dotted identifier(s), and a
///   keyword argument, give no edge and are counted (`CallStats::dispatch_arg_unresolved`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchRule {
    #[serde(default)]
    pub receiver: Option<String>,
    #[serde(default)]
    pub caller: Option<String>,
    /// Glob on the callee name of a call site (argument form, with `arg`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callee: Option<String>,
    /// 1-based position of the positional argument that names the target (with `callee`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arg: Option<usize>,
    pub to: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub aliases: HashMap<String, String>,
    #[serde(default)]
    pub stop_words: Vec<String>,
    #[serde(default = "default_exact_phrase_boost")]
    pub exact_phrase_boost: u32,
    #[serde(default = "default_true")]
    pub fuzzy_fallback: bool,
    #[serde(default = "default_true")]
    pub sanitize_prompt_injections: bool,
}

fn default_true() -> bool {
    true
}

fn default_exact_phrase_boost() -> u32 {
    60
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContractsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub grpc: Option<GrpcConfig>,
    #[serde(default)]
    pub spring: Option<SpringConfig>,
    #[serde(default)]
    pub openapi: Option<OpenApiConfig>,
    #[serde(default)]
    pub asyncapi: Option<AsyncApiConfig>,
    #[serde(default)]
    pub cpp: Option<CppConfig>,
    #[serde(default)]
    pub patterns: Vec<CustomPatternConfig>,
    /// Calls of a project's own outbox / enqueue / publish helper that name a topic or a queue
    /// (9.0 T14b), read from the syntax tree of TypeScript and JavaScript files.
    #[serde(default)]
    pub producer_calls: Vec<ProducerCallConfig>,
    /// What a `${KEY:default}` in a topic / queue / destination position of a source file does
    /// with its default (9.0 T23): `strip` (the default) drops it, `keep` may use it as the name.
    #[serde(default)]
    pub placeholder_defaults: PlaceholderDefaults,
}

/// `[engines.contracts] placeholder_defaults`: one rule for every broker and every language.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PlaceholderDefaults {
    /// `${KEY:default}` becomes the unresolved `${KEY}`: the inline default is never a name.
    #[default]
    Strip,
    /// The default may be the topic name when it passes the name gates and the key is not a
    /// credential's (`config_values::apply_placeholder_defaults`); such a name is `heuristic`.
    Keep,
}

impl<'de> Deserialize<'de> for PlaceholderDefaults {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            "strip" => Ok(Self::Strip),
            "keep" => Ok(Self::Keep),
            other => Err(serde::de::Error::custom(format!(
                "placeholder_defaults = {other:?} is invalid: expected \"strip\" or \"keep\""
            ))),
        }
    }
}

/// The most `[[engines.contracts.producer_calls]]` entries read; the rest are ignored (`doctor`
/// warns).
pub const MAX_PRODUCER_CALLS: usize = 64;

/// A helper that produces to a topic or a queue, declared by the project:
/// `JobsOutboxEntity.createJob({ type: JobType.SCAN, target: Queue.STORAGE })`,
/// `streamPublisher.publish(Streams.USER_CREATED, event)`.
///
/// The call is read where the file's syntax tree has it (never in a string or a comment), and
/// every producer it yields is `heuristic`: the helper is a name the operator vouches for, not
/// a known library API. An argument that cannot be resolved to a name (a parameter, a lookup
/// table) yields nothing and is counted (`IndexHealth::declared_call_sites_dynamic`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerCallConfig {
    pub name: String,
    /// `createJob` (any receiver) or `JobsOutboxEntity.createJob` (the receiver's last
    /// identifiers must be `JobsOutboxEntity`).
    pub callee: String,
    /// The argument read (0-based).
    #[serde(default)]
    pub arg: usize,
    /// Keys of the object literal at `arg` whose value is a topic or an event / job type: a
    /// member reference keeps its member key, so a consumer naming the same member meets it.
    #[serde(default)]
    pub topic_keys: Vec<String>,
    /// Keys of the object literal at `arg` whose value is a queue name: an enum member resolves
    /// to its string value, as the argument of `new Queue(...)` does.
    #[serde(default)]
    pub queue_keys: Vec<String>,
}

impl ProducerCallConfig {
    /// The callee split into its optional receiver qualifier and its method name; `None` for a
    /// callee that is not a dotted identifier path.
    pub fn callee_parts(&self) -> Option<(Option<&str>, &str)> {
        let callee = self.callee.trim();
        let (receiver, method) = match callee.rsplit_once('.') {
            Some((r, m)) => (Some(r), m),
            None => (None, callee),
        };
        let ident = |s: &str| {
            !s.is_empty()
                && s.split('.').all(|p| {
                    !p.is_empty()
                        && p.chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
                })
        };
        (ident(method) && receiver.is_none_or(ident)).then_some((receiver, method))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CppConfig {
    #[serde(default)]
    pub include_paths: Vec<String>,
}

fn default_group_1() -> usize {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomPatternConfig {
    pub name: String,
    pub kind: PatternKind,
    #[serde(default)]
    pub file_pattern: Option<String>,
    pub regex: String,
    #[serde(default = "default_group_1")]
    pub target_group: usize,
    /// A fixed topic: every match of `regex` names this topic, whatever the matched text
    /// holds (a call through a handle such as `reportQueue.add(` that carries no name).
    /// Replaces `target_group`, which must then stay at its default.
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub consumer_group: Option<usize>,
    /// Confidence of the topic edges this pattern produces (`topic_producer` /
    /// `topic_consumer` only). Absent means `heuristic`: a regex cannot tell a
    /// literal topic from an emission routed through a mapping table.
    #[serde(default)]
    pub confidence: Option<PatternConfidence>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PatternConfidence {
    Exact,
    Heuristic,
}

/// Splits `text` at the commas that are not inside braces.
pub(crate) fn split_top_level(text: &str) -> Vec<&str> {
    let (mut parts, mut depth, mut from) = (Vec::new(), 0usize, 0);
    for (i, c) in text.char_indices() {
        match c {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&text[from..i]);
                from = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&text[from..]);
    parts
}

/// Why a `file_pattern` is refused at load, if it is: braces that nest or do not close.
/// Accepted: one level of braces (`*.{ts,tsx}`), comma lists (`*.ts,*.tsx`), whitespace around
/// an alternative trimmed.
pub fn file_pattern_error(fp: &str) -> Option<&'static str> {
    let mut depth = 0usize;
    for c in fp.chars() {
        match c {
            '{' if depth == 1 => return Some("nested braces are not supported"),
            '{' => depth += 1,
            '}' if depth == 0 => return Some("a `}` has no opening `{`"),
            '}' => depth -= 1,
            _ => {}
        }
    }
    (depth != 0).then_some("a `{` is never closed")
}

/// The alternatives of a `file_pattern`: a comma list (`*.ts,*.tsx`) and braces
/// (`*.{ts,tsx}`) expanded, each trimmed and without its leading `*`. At most 256. An
/// alternative that is empty (`*.ts,`, `*.{ts,}`) is dropped, so it cannot match every file;
/// only a pattern that is `*` alone selects all. Braces that nest are refused at load
/// ([`file_pattern_error`]).
pub fn file_pattern_alternatives(fp: &str) -> Vec<String> {
    const MAX_ALTERNATIVES: usize = 256;
    // An empty pattern or `*` alone selects every file.
    let select_all = fp.trim().chars().all(|c| c == '*');
    let mut work: Vec<String> = split_top_level(fp)
        .into_iter()
        .rev()
        .map(str::to_string)
        .collect();
    let mut out: Vec<String> = Vec::new();
    while let Some(text) = work.pop() {
        if out.len() + work.len() >= MAX_ALTERNATIVES {
            break;
        }
        match (text.find('{'), text.find('}')) {
            (Some(open), Some(close)) if open < close => {
                let (head, inner, tail) =
                    (&text[..open], &text[open + 1..close], &text[close + 1..]);
                work.extend(
                    inner
                        .split(',')
                        .rev()
                        .map(|alt| format!("{head}{alt}{tail}")),
                );
            }
            _ => {
                let alt = text.trim().trim_start_matches('*');
                if select_all || !alt.trim_start_matches('.').is_empty() {
                    out.push(alt.to_string());
                }
            }
        }
    }
    out
}

/// Whether `path` is selected by the already expanded alternative `alt` (see
/// [`file_pattern_alternatives`]). The one rule for every `file_pattern` consumer (contract
/// patterns, `[[coverage.candidates]]`, `[[coverage.ignore_rule]]`, the "matches no file" warning):
/// - an alternative with a `/` is a substring of the whole path (`orders/`, `src/orders/a.ts`);
/// - any other is a suffix of the FILE NAME only: `*.ts` and `.ts` select `a.ts` but not `a.tsx`
///   and not `/srv/charts/x.py`; a bare name (`worker.ts`) selects a file named exactly that or
///   ending with it (`workflow.worker.ts`), never a directory that merely contains the text;
/// - the empty alternative (pattern `*` or empty) selects every file.
pub fn alternative_selects(alt: &str, path: &str) -> bool {
    if alt.contains('/') {
        return path.contains(alt);
    }
    // No `/` in `alt`, so a path suffix of its length lies inside the file name.
    path.ends_with(alt)
}

/// Whether `path` is selected by any alternative of `file_pattern` (see [`alternative_selects`]).
pub fn file_pattern_selects(file_pattern: &str, path: &str) -> bool {
    file_pattern_alternatives(file_pattern)
        .iter()
        .any(|a| alternative_selects(a, path))
}

impl CustomPatternConfig {
    /// The `file_pattern` expanded once, for [`alternative_selects`]. `None` means every file.
    pub fn file_alternatives(&self) -> Option<Vec<String>> {
        self.file_pattern.as_deref().map(file_pattern_alternatives)
    }

    /// Whether this pattern is evaluated on `path` (the same matcher as `CompiledPattern`).
    pub fn applies_to(&self, path: &str) -> bool {
        self.file_pattern
            .as_deref()
            .is_none_or(|fp| file_pattern_selects(fp, path))
    }

    /// Why this pattern's `topic` is unusable, if it is: blank, or combined with a
    /// `target_group` other than the default.
    pub fn topic_error(&self) -> Option<&'static str> {
        let topic = self.topic.as_deref()?;
        if topic.trim().is_empty() {
            Some("topic is empty")
        } else if self.target_group != default_group_1() {
            Some("topic and target_group are exclusive: topic replaces the captured group")
        } else {
            None
        }
    }

    /// Whether the topic edges of this pattern are reported as `exact`.
    pub fn is_exact(&self) -> bool {
        self.confidence == Some(PatternConfidence::Exact)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PatternKind {
    TopicProducer,
    TopicConsumer,
    Saga,
    Rpc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcConfig {
    #[serde(default)]
    pub proto_dirs: Vec<String>,
    #[serde(default)]
    pub controller_annotations: Vec<String>,
    #[serde(default = "default_true")]
    pub canonical_fqcn_projection: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpringConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub property_files: Vec<String>,
    #[serde(default = "default_true")]
    pub resolve_placeholders: bool,
    #[serde(default = "default_true")]
    pub auto_redact_secrets: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenApiConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub spec_files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AsyncApiConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub spec_files: Vec<String>,
    #[serde(default = "default_true")]
    pub infer_string_topics: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadGovernanceMode {
    #[default]
    AllowAll,
    AuditWarn,
    EnforceRefusal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub enforce_git_hooks: bool,
    #[serde(default = "default_true")]
    pub cryptographic_audit_trail: bool,
    #[serde(default)]
    pub read_governance_mode: ReadGovernanceMode,
    #[serde(default)]
    pub stop_rules: HashMap<CompactStr, String>,
    #[serde(default)]
    pub skills: HashMap<CompactStr, String>,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            enforce_git_hooks: true,
            cryptographic_audit_trail: true,
            read_governance_mode: ReadGovernanceMode::AllowAll,
            stop_rules: HashMap::new(),
            skills: HashMap::new(),
        }
    }
}

const PROHIBITED_ROOTS: &[&str] = &[
    "/",
    "/etc",
    "/var",
    "/tmp",
    "/Users",
    "/home",
    "/root",
    "C:\\",
    "C:\\Windows",
    "C:\\Users",
    "C:\\Program Files",
];

fn validate_not_prohibited(path: &Path) -> Result<(), ConfigError> {
    let path_str = path.to_string_lossy();
    for &prohibited in PROHIBITED_ROOTS {
        #[cfg(any(target_os = "windows", target_os = "macos"))]
        let match_cond = path_str.to_lowercase() == prohibited.to_lowercase();
        #[cfg(not(any(target_os = "windows", target_os = "macos")))]
        let match_cond = path_str == prohibited;

        if match_cond {
            return Err(ConfigError::ProhibitedRootConfigured(path_str.into_owned()));
        }
    }
    Ok(())
}

/// Expands environment variables and globs in root configurations.
///
/// `workspace_root` is the raw `[workspace] workspace_root` value (itself possibly
/// containing an OS env var reference, e.g. `${WORKSPACE_ROOT:-.}`). It is resolved
/// once up front so that `${workspace_root}` placeholders inside each root string
/// resolve to it, in addition to real OS environment variables.
pub fn expand_roots(
    raw_roots: &[String],
    base_dir: &Path,
    workspace_root: &str,
) -> Result<Vec<PathBuf>, ConfigError> {
    let mut resolved = Vec::new();

    let resolved_workspace_root = shellexpand::env_with_context(workspace_root, |var| {
        Ok(std::env::var(var).ok().map(Cow::Owned))
    })
    .map_err(|e: shellexpand::LookupError<std::convert::Infallible>| {
        ConfigError::EnvExpansionFailed(e.to_string())
    })?
    .into_owned();

    for raw in raw_roots {
        let expanded = shellexpand::env_with_context(raw, |var| {
            if var == "workspace_root" {
                return Ok(Some(Cow::Borrowed(resolved_workspace_root.as_str())));
            }
            Ok(std::env::var(var).ok().map(Cow::Owned))
        })
        .map_err(|e: shellexpand::LookupError<std::convert::Infallible>| {
            ConfigError::EnvExpansionFailed(e.to_string())
        })?;

        let path_pattern = if Path::new(expanded.as_ref()).is_absolute() {
            expanded.into_owned()
        } else {
            base_dir
                .join(expanded.as_ref())
                .to_string_lossy()
                .into_owned()
        };

        if path_pattern.contains('*') || path_pattern.contains('?') {
            let glob_entries = glob::glob_with(
                &path_pattern,
                glob::MatchOptions {
                    case_sensitive: false,
                    require_literal_separator: true,
                    require_literal_leading_dot: true,
                },
            )
            .map_err(|e| ConfigError::GlobPatternError(path_pattern.clone(), e.to_string()))?;

            for entry in glob_entries {
                let path = entry.map_err(|e| ConfigError::GlobPathError(e.to_string()))?;
                if path.is_dir() {
                    let canonical = dunce::canonicalize(&path)
                        .map_err(|e| ConfigError::InvalidRootPath(path.display().to_string(), e))?;
                    validate_not_prohibited(&canonical)?;
                    if !resolved.contains(&canonical) {
                        resolved.push(canonical);
                    }
                }
            }
        } else {
            let path = PathBuf::from(path_pattern);
            if path.exists() && path.is_dir() {
                let canonical = dunce::canonicalize(&path)
                    .map_err(|e| ConfigError::InvalidRootPath(path.display().to_string(), e))?;
                validate_not_prohibited(&canonical)?;
                if !resolved.contains(&canonical) {
                    resolved.push(canonical);
                }
            }
        }
    }

    if resolved.is_empty() {
        return Err(ConfigError::NoValidRootsConfigured);
    }

    Ok(resolved)
}

impl Config {
    /// Rewrites relative `[engines.policy.skills]` paths so they resolve against the
    /// config file's own directory rather than the process working directory.
    ///
    /// Without this, a skill would be found by `doctor` (run from the repo root) but
    /// not by the server (spawned by an IDE with an arbitrary cwd), or vice versa.
    pub fn resolve_skill_paths(&mut self, base_dir: &Path) {
        let Some(policy) = self.engines.policy.as_mut() else {
            return;
        };
        for path in policy.skills.values_mut() {
            let p = Path::new(path.as_str());
            if p.is_absolute() || p.exists() {
                continue;
            }
            let joined = base_dir.join(p);
            if joined.exists() {
                *path = joined.to_string_lossy().into_owned();
            }
        }
    }
    /// Expands `[workspace] workspace_root` (env vars, `${WORKSPACE_ROOT:-..}`)
    /// and resolves it against `base_dir` — the config file's directory, the same
    /// base `expand_roots` uses — storing the canonical result in
    /// `resolved_workspace_root`. Must run while the process CWD is still the one
    /// `base_dir` was discovered from when `base_dir` is itself relative.
    pub fn resolve_workspace_root(&mut self, base_dir: &Path) {
        let raw = &self.workspace.workspace_root;
        let expanded = match shellexpand::env_with_context(raw, |var| {
            Ok::<_, std::convert::Infallible>(std::env::var(var).ok().map(Cow::Owned))
        }) {
            Ok(e) => e.into_owned(),
            Err(e) => {
                tracing::warn!(target: "mesh::config", "workspace_root expansion failed: {e}");
                return;
            }
        };
        let joined = if Path::new(&expanded).is_absolute() {
            PathBuf::from(expanded)
        } else {
            base_dir.join(expanded)
        };
        match dunce::canonicalize(&joined) {
            Ok(root) => self.workspace.resolved_workspace_root = Some(root),
            Err(e) => tracing::warn!(
                target: "mesh::config",
                "workspace_root {} does not resolve ({e}); relative scopes fall back to the process CWD",
                joined.display()
            ),
        }
    }

    pub fn load_from_str(content: &str) -> Result<Self, ConfigError> {
        let cfg: Config = toml::from_str(content)?;
        let contract_patterns = cfg.engines.contracts.iter().flat_map(|c| &c.patterns);
        let patterns = contract_patterns
            .map(|p| ("engines.contracts.patterns", &p.file_pattern))
            .chain(
                cfg.coverage
                    .candidates
                    .iter()
                    .map(|c| ("coverage.candidates", &c.file_pattern)),
            )
            .chain(
                cfg.coverage
                    .ignore_rule
                    .iter()
                    .map(|r| ("coverage.ignore_rule", &r.file_pattern)),
            );
        for p in cfg.engines.contracts.iter().flat_map(|c| &c.patterns) {
            if let Some(why) = p.topic_error() {
                return Err(ConfigError::InvalidPatternTopic(p.name.clone(), why));
            }
        }
        for (table, fp) in patterns {
            if let Some(why) = fp
                .as_deref()
                .and_then(|fp| file_pattern_error(fp).map(|w| (fp, w)))
            {
                return Err(ConfigError::InvalidFilePattern(
                    table,
                    why.0.to_string(),
                    why.1,
                ));
            }
        }
        for (table, regex) in cfg
            .coverage
            .candidates
            .iter()
            .map(|c| ("coverage.candidates", &c.regex))
            .chain(
                cfg.coverage
                    .ignore_rule
                    .iter()
                    .map(|r| ("coverage.ignore_rule", &r.regex)),
            )
        {
            match regex::Regex::new(regex) {
                Err(e) => {
                    return Err(ConfigError::InvalidRegex(
                        table,
                        regex.clone(),
                        e.to_string(),
                    ))
                }
                // Every position would match: one candidate per line, or every candidate ignored.
                Ok(re) if re.is_match("") => {
                    return Err(ConfigError::InvalidRegex(
                        table,
                        regex.clone(),
                        "matches the empty text".to_string(),
                    ))
                }
                Ok(_) => {}
            }
        }
        Ok(cfg)
    }

    pub fn load_from_file(path: &Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::IoError(path.to_path_buf(), e))?;
        Self::load_from_str(&content)
    }

    pub fn resolve_allowed_roots(&self, base_dir: &Path) -> Result<Vec<PathBuf>, ConfigError> {
        expand_roots(
            &self.workspace.roots,
            base_dir,
            &self.workspace.workspace_root,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_patterns_expand_braces_and_commas() {
        let alts = |fp| file_pattern_alternatives(fp);
        assert_eq!(alts("*.ts"), vec![".ts"]);
        assert_eq!(alts("*.{ts,tsx}"), vec![".ts", ".tsx"]);
        assert_eq!(alts("*.ts, *.tsx"), vec![".ts", ".tsx"]);
        assert_eq!(
            alts("src/{a,b}/*.{ts,js},*.py"),
            vec![
                "src/a/*.ts",
                "src/a/*.js",
                "src/b/*.ts",
                "src/b/*.js",
                ".py"
            ]
        );
        assert!(file_pattern_selects("*.{ts,tsx}", "/w/a/button.tsx"));
        assert!(file_pattern_selects("*.{ts,tsx}", "/w/a/x.ts"));
        assert!(!file_pattern_selects("*.{kt,swift}", "/w/a/x.ts"));
        assert!(file_pattern_selects(
            "*.{go,rs}",
            "/Users/me/workspaces/a.rs"
        ));
        assert!(!file_pattern_selects(
            "*.{go,rs}",
            "/Users/me/workspaces/a.ts"
        ));
    }

    #[test]
    fn extension_is_a_file_name_suffix_never_a_substring() {
        for fp in ["*.ts", ".ts"] {
            assert!(file_pattern_selects(fp, "/w/a.ts"), "{fp}");
            assert!(file_pattern_selects(fp, "/w/ts/b.ts"), "{fp}");
            // A directory or a file named with the letters is not an extension match.
            assert!(!file_pattern_selects(fp, "/srv/charts/x.py"), "{fp}");
            assert!(!file_pattern_selects(fp, "/w/ts-utils/a.py"), "{fp}");
            assert!(!file_pattern_selects(fp, "/w/a.tsx"), "{fp}");
            assert!(!file_pattern_selects(fp, "/w/ts/a.test.js"), "{fp}");
        }
        assert!(file_pattern_selects(r"*.ts", r"C:\w\a.ts"));
        assert!(!file_pattern_selects(r"*.ts", r"C:\charts\x.py"));
    }

    #[test]
    fn bare_name_is_a_file_name_equal_or_suffix_and_a_slash_is_a_path_fragment() {
        assert!(file_pattern_selects("worker.ts", "/w/worker.ts"));
        assert!(file_pattern_selects("worker.ts", "/w/workflow.worker.ts"));
        assert!(file_pattern_selects("*Proxy.java", "/w/OrderProxy.java"));
        // Not the name of the file: a directory called so, or a longer extension.
        assert!(!file_pattern_selects("worker.ts", "/w/worker.ts/a.py"));
        assert!(!file_pattern_selects("worker.ts", "/w/worker.tsx"));
        assert!(!file_pattern_selects("worker", "/w/worker/a.ts"));
        assert!(file_pattern_selects("orders/", "/w/svc/orders/a.ts"));
        assert!(file_pattern_selects(
            "svc/orders/a.ts",
            "/w/svc/orders/a.ts"
        ));
        assert!(!file_pattern_selects("orders/", "/w/svc/order/a.ts"));
        // Comma lists mix the three forms.
        assert!(file_pattern_selects("*.py, orders/, worker.ts", "/w/a.py"));
        assert!(file_pattern_selects(
            "*.py, orders/, worker.ts",
            "/w/orders/a.go"
        ));
        assert!(file_pattern_selects(
            "*.py, orders/, worker.ts",
            "/w/x/worker.ts"
        ));
        assert!(!file_pattern_selects(
            "*.py, orders/, worker.ts",
            "/w/x/a.go"
        ));
    }

    #[test]
    fn empty_alternatives_select_nothing_and_nested_braces_are_refused() {
        for fp in ["*.ts,", "*.{ts,}", "*.ts, ", ",*.ts", "*.ts,,"] {
            assert!(file_pattern_selects(fp, "/w/a.ts"), "{fp}");
            assert!(!file_pattern_selects(fp, "/w/a.py"), "{fp}");
        }
        // `*` alone is the one pattern that selects everything.
        assert!(file_pattern_selects("*", "/w/a.py"));
        // An empty pattern selects every file.
        assert!(file_pattern_selects("", "/w/a.py"));
        assert_eq!(file_pattern_error("*.{ts,tsx}"), None);
        assert_eq!(
            file_pattern_error("*.{a,{b,c}}"),
            Some("nested braces are not supported")
        );
        assert_eq!(file_pattern_error("*.{ts"), Some("a `{` is never closed"));
        assert_eq!(
            file_pattern_error("*.ts}"),
            Some("a `}` has no opening `{`")
        );
        let base = "[workspace]\nname = \"w\"\nroots = [\".\"]\n";
        let nested = format!(
            "{base}[[coverage.candidates]]\nregex = 'a'\nfile_pattern = \"*.{{a,{{b,c}}}}\"\nreason = \"r\"\n"
        );
        let err = Config::load_from_str(&nested)
            .expect_err("nested")
            .to_string();
        assert!(
            err.contains("[[coverage.candidates]]") && err.contains("nested braces"),
            "{err}"
        );
        let pattern = format!(
            "{base}[engines.contracts]\nenabled = true\n[[engines.contracts.patterns]]\nname = \"p\"\nkind = \"saga\"\nregex = 'x'\nfile_pattern = \"*.{{ts\"\n"
        );
        assert!(Config::load_from_str(&pattern).is_err());
    }

    /// The agent guide prints the default exclude list (the key replaces it): what it prints is what
    /// the code defaults to, so the guide cannot drift.
    #[test]
    fn the_guides_default_exclude_list_is_the_one_in_the_code() {
        // The strings of the first `exclude_patterns = [ ... ]` block of a doc.
        let printed = |doc: &str| -> Vec<String> {
            let block = &doc[doc.find("exclude_patterns = [").expect("a block")..];
            let block = &block[..block.find(']').expect("a closing bracket")];
            block
                .split('"')
                .skip(1)
                .step_by(2)
                .map(str::to_string)
                .collect()
        };
        let events = include_str!("../../../docs/agent-configure-events.md");
        assert_eq!(printed(events), default_exclude_patterns());
        // The setup guide prints the default list followed by the operator's own entries.
        let setup = printed(include_str!("../../../docs/agent-setup.md"));
        assert!(default_exclude_patterns().iter().all(|p| setup.contains(p)));
    }

    #[test]
    fn an_explicit_exclude_list_is_checked_for_the_secret_defaults() {
        let list = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(missing_secret_excludes(&default_exclude_patterns()).is_empty());
        assert_eq!(
            missing_secret_excludes(&list(&["**/node_modules/**", "**/dist/**"])),
            vec![".env*", "*.pem", "*.key", "id_rsa*", "secrets/"]
        );
        assert_eq!(
            missing_secret_excludes(&list(&[".env*", "**/*.pem", "**/*.key", "**/id_rsa*"])),
            vec!["secrets/"]
        );
    }

    #[test]
    fn a_coverage_regex_that_does_not_compile_or_matches_nothing_in_particular_is_refused() {
        let base = "[workspace]\nname = \"w\"\nroots = [\".\"]\n";
        let ok = format!(
            "{base}[[coverage.candidates]]\nregex = 'emitDomain\\('\nreason = \"r\"\n[[coverage.ignore_rule]]\nregex = 'res'\nfile_pattern = \"*.ts\"\nreason = \"r\"\n"
        );
        let cfg = Config::load_from_str(&ok).expect("valid");
        assert_eq!(cfg.coverage.candidates.len(), 1);
        assert_eq!(cfg.coverage.ignore_rule.len(), 1);
        let bad = format!("{base}[[coverage.candidates]]\nregex = 'a('\nreason = \"r\"\n");
        assert!(Config::load_from_str(&bad)
            .expect_err("bad regex")
            .to_string()
            .contains("[[coverage.candidates]]"));
        let empty = format!("{base}[[coverage.ignore_rule]]\nregex = 'a*'\nreason = \"r\"\n");
        assert!(Config::load_from_str(&empty).is_err());
        let no_reason = format!("{base}[[coverage.candidates]]\nregex = 'a'\n");
        assert!(Config::load_from_str(&no_reason).is_err());
    }

    #[test]
    fn cache_section_defaults_parses_and_rejects_unknown_keys() {
        let base = "[workspace]\nname = \"w\"\nroots = [\".\"]\n";
        let cfg = Config::load_from_str(base).expect("no [cache]");
        assert_eq!(cfg.cache.max_size_mb, 2048);
        let cfg = Config::load_from_str(&format!("{base}[cache]\nmax_size_mb = 10\n"))
            .expect("[cache] max_size_mb");
        assert_eq!(cfg.cache.max_size_mb, 10);
        assert!(Config::load_from_str(&format!("{base}[cache]\nmax_size = 10\n")).is_err());
    }

    #[test]
    fn placeholder_defaults_is_strip_keep_or_an_error_naming_the_key() {
        let base = "[workspace]\nname = \"w\"\nroots = [\".\"]\n[engines.contracts]\n";
        let mode = |extra: &str| {
            Config::load_from_str(&format!("{base}{extra}"))
                .map(|c| c.engines.contracts.expect("contracts").placeholder_defaults)
        };
        assert_eq!(mode("").expect("absent"), PlaceholderDefaults::Strip);
        assert_eq!(
            mode("placeholder_defaults = \"strip\"\n").expect("strip"),
            PlaceholderDefaults::Strip
        );
        assert_eq!(
            mode("placeholder_defaults = \"keep\"\n").expect("keep"),
            PlaceholderDefaults::Keep
        );
        for bad in ["\"Keep\"", "\"all\"", "true", "\"\""] {
            let err = mode(&format!("placeholder_defaults = {bad}\n")).expect_err(bad);
            assert!(
                err.to_string().contains("placeholder_defaults"),
                "{bad}: {err}"
            );
        }
    }

    #[test]
    fn crawl_max_depth_defaults_to_24_and_accepts_only_1_to_64() {
        let base = "[workspace]\nname = \"w\"\nroots = [\".\"]\n";
        let depth = |extra: &str| {
            Config::load_from_str(&format!("{base}{extra}")).map(|c| c.workspace.crawl_depth())
        };
        assert_eq!(depth("").expect("absent"), 24);
        assert_eq!(depth("crawl_max_depth = 1\n").expect("1"), 1);
        assert_eq!(depth("crawl_max_depth = 64\n").expect("64"), 64);
        assert_eq!(depth("crawl_max_depth = 12\n").expect("12"), 12);
        for bad in ["0", "65", "-1", "\"deep\""] {
            let err = depth(&format!("crawl_max_depth = {bad}\n")).expect_err(bad);
            assert!(err.to_string().contains("crawl_max_depth"), "{bad}: {err}");
        }
    }

    #[test]
    fn pattern_confidence_key_is_strict() {
        let base = "[workspace]\nname = \"w\"\nroots = [\".\"]\n[engines.contracts]\n[[engines.contracts.patterns]]\nname = \"p\"\nkind = \"topic_producer\"\nregex = 'x(.)'\n";
        let pats = |extra: &str| {
            Config::load_from_str(&format!("{base}{extra}"))
                .map(|c| c.engines.contracts.expect("contracts").patterns[0].is_exact())
        };
        assert!(!pats("").expect("default"));
        assert!(pats("confidence = \"exact\"\n").expect("exact"));
        assert!(!pats("confidence = \"heuristic\"\n").expect("heuristic"));
        assert!(pats("confidence = \"certain\"\n").is_err());
        assert!(pats("confidance = \"exact\"\n").is_err());
    }

    #[test]
    fn test_skill_paths_resolve_against_config_dir() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agents = tmp.path().join(".agents");
        std::fs::create_dir_all(agents.join("skills")).expect("mkdir");
        std::fs::write(agents.join("skills/proto.md"), "# Proto").expect("write");

        let mut cfg = Config::load_from_str(
            r#"
[workspace]
name = "t"
version = "0"
roots = ["."]

[engines.policy.skills]
"proto-registry" = "skills/proto.md"
"absent" = "skills/nope.md"
"#,
        )
        .expect("config");

        cfg.resolve_skill_paths(&agents);
        let skills = &cfg.engines.policy.as_ref().expect("policy").skills;

        // An existing file is rewritten to a path that resolves from any cwd.
        let resolved = skills.get("proto-registry").expect("key");
        assert!(std::path::Path::new(resolved).exists(), "{resolved}");
        // A path that resolves nowhere is left untouched so doctor reports it verbatim.
        assert_eq!(
            skills.get("absent").map(String::as_str),
            Some("skills/nope.md")
        );
    }

    fn load_with(extra: &str) -> Result<Config, ConfigError> {
        Config::load_from_str(&format!(
            "[workspace]\nname = \"w\"\nroots = [\".\"]\n[[engines.contracts.patterns]]\nname = \"p\"\nkind = \"topic_producer\"\nregex = 'x'\n{extra}"
        ))
    }

    #[test]
    fn pattern_topic_must_be_non_blank_and_exclusive_with_target_group() {
        let topic = |c: Config| c.engines.contracts.unwrap().patterns[0].topic.clone();
        assert_eq!(
            topic(load_with("topic = \"report-jobs\"\n").unwrap()).as_deref(),
            Some("report-jobs")
        );
        // The default group spelled out is no conflict.
        assert!(load_with("topic = \"q\"\ntarget_group = 1\n").is_ok());
        assert!(load_with("").is_ok());
        for bad in [
            "topic = \"\"\n",
            "topic = \"  \\t\"\n",
            "topic = \"q\"\ntarget_group = 2\n",
        ] {
            let err = load_with(bad).unwrap_err();
            assert!(
                matches!(err, ConfigError::InvalidPatternTopic(..)),
                "{bad}: {err}"
            );
        }
    }
}
