//! Spring Cloud Stream bindings (9.0, ticket T28).
//!
//! A functional bean, a `StreamBridge.send` or a `@StreamListener` names a *binding*; the
//! topic is the binding's `destination` in the configuration of the same module. This module
//! holds what each module's build file, configuration and sources say, and resolves a source
//! file's [`ScsSite`]s against it when the file is folded into the graph.
//!
//! - **Module**: the nearest ancestor directory that holds a `pom.xml` /
//!   `build.gradle(.kts)` or a `src/main`. Without a build file of its own it takes the
//!   dependencies of the nearest build file above it, never configuration or beans. Nothing
//!   crosses modules; test source sets (see [`is_test_source_set`]) contribute and emit nothing.
//! - **Gate** (beans): the module's own build file declares a Spring Cloud Stream artifact
//!   outside test scope, or its configuration sets `spring.cloud.stream.*`.
//! - **Which beans are bound**: those named by `spring.cloud.function.definition`; without
//!   one, the module's only functional bean, else the beans with a configured destination
//!   (the others are counted, [`ScsStats::beans_unbound`]).
//! - **Destination**: one value in the default documents that no profile changes is `exact`.
//!   Otherwise every candidate is emitted `heuristic`: a profile never wins silently. With no
//!   destination the topic is the binding name (the framework default), `heuristic`.
//! - **Cut configuration**: when a cap dropped entries of a module, or one of its
//!   configuration files was not read (size, binary, read error), a binding with no
//!   destination left is unresolved, never the framework default, and nothing is `exact`.
//! - **Broker**: the binding's binder, else the module's only binder dependency, else unknown.
//!
//! Secrets (commandment 5): of a configuration file only destinations that pass the printable
//! name rules, binding / function identifiers and binder *types* (as [`Broker`]) are kept.
//! A destination that fails them is remembered as present, never as text.

use crate::config::PlaceholderDefaults;
use crate::config_values::{apply_placeholder_defaults, is_multi_document, name_shaped};
use crate::contracts::Broker;
use crate::member_consts::{constant_is_a_name, name_is_printable};
use crate::properties::PropertyRegistry;
use crate::types::CompactStr;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

/// Groups (and their sub-groups) whose `*-stream-binder` artifacts are Spring Cloud Stream
/// binders. `spring-cloud-stream*` and `spring-cloud-starter-stream-*` need no group.
const BINDER_GROUPS: [&str; 8] = [
    "org.springframework",
    "com.azure.spring",
    "com.microsoft.azure",
    "com.google.cloud",
    "com.solace",
    "com.alibaba.cloud",
    "io.awspring.cloud",
    "software.amazon",
];
/// Destination entries kept per module; more are dropped and the module is counted capped.
pub const MAX_BINDINGS_PER_MODULE: usize = 1024;
/// Distinct destination values one binding keeps from the default (or the profile) documents:
/// every site of the binding gets each of them.
const MAX_VALUES_PER_BINDING: usize = 8;
/// Names one comma-separated destination may list.
const MAX_NAMES_PER_DESTINATION: usize = 8;
/// Highest binding index (`name-in-N`) read.
const MAX_BINDING_INDEX: u8 = 15;
const MAX_IDENT_LEN: usize = 200;

/// One place of a source file that names a binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScsSite {
    pub line: u32,
    pub line_end: u32,
    pub kind: ScsSiteKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScsSiteKind {
    /// A `@Bean` returning a `java.util.function` type or a Kotlin function type.
    Bean {
        name: CompactStr,
        inputs: u8,
        outputs: u8,
    },
    /// `@StreamListener("binding")`.
    Listener { binding: CompactStr },
    /// `@SendTo("binding")` of a `@StreamListener`.
    SendTo { binding: CompactStr },
    /// `StreamBridge.send("binding or destination", ..)`.
    Bridge { target: CompactStr },
}

/// The Spring Cloud Stream facts of one source file (part of the cached file index).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScsSource {
    pub repo_id: crate::types::RepoId,
    pub sites: Vec<ScsSite>,
    /// `StreamBridge.send` / `@StreamListener` / `@SendTo` names that are not a readable
    /// literal or same-file constant.
    pub unresolved: u32,
    /// Functional beans whose name is not statically readable, or whose curried type is
    /// deeper than the reader goes.
    pub beans_unread: u32,
    /// Sites the per-file cap dropped.
    pub dropped: u32,
}

impl ScsSource {
    pub fn is_empty(&self) -> bool {
        self.sites.is_empty() && self.unresolved == 0 && self.beans_unread == 0 && self.dropped == 0
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScsBuild {
    /// A Spring Cloud Stream artifact outside test scope.
    pub stream: bool,
    binders: BTreeSet<Broker>,
    /// A binder artifact of a broker this build does not know.
    unknown_binder: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Destination {
    /// One value, possibly a comma-separated list, already checked and masked.
    Names(String),
    /// A destination is set but is not a printable name.
    Withheld,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Fact {
    Destination(String, Destination),
    Definition(Vec<String>),
    Rename(String, String),
    BindingBinder(String, String),
    BinderType(String, Option<Broker>),
    DefaultBinder(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScsConfig {
    /// `(from a profile, fact)`.
    facts: Vec<(bool, Fact)>,
    uses_stream: bool,
    /// Entries the cap dropped.
    dropped: u32,
}

/// What one file contributes to its module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScsFile {
    Build(ScsBuild),
    Config(ScsConfig),
    /// A configuration file that was refused (size, binary, read error): whatever it binds
    /// is unknown, which is not the same as nothing.
    UnreadConfig,
    Source {
        beans: Vec<CompactStr>,
        unresolved: u32,
        beans_unread: u32,
        dropped: u32,
    },
}

impl ScsFile {
    pub fn from_source(source: &ScsSource) -> Option<Self> {
        (!source.is_empty()).then(|| Self::Source {
            beans: source
                .sites
                .iter()
                .filter_map(|s| match &s.kind {
                    ScsSiteKind::Bean { name, .. } => Some(name.clone()),
                    _ => None,
                })
                .collect(),
            unresolved: source.unresolved,
            beans_unread: source.beans_unread,
            dropped: source.dropped,
        })
    }
}

pub fn is_build_file(name: &str) -> bool {
    matches!(name, "pom.xml" | "build.gradle" | "build.gradle.kts")
}

/// Whether `name` is a Spring Boot configuration file (`application[-profile].yml`, ...).
pub fn is_spring_config(name: &str) -> bool {
    let Some((stem, ext)) = name.rsplit_once('.') else {
        return false;
    };
    matches!(ext, "yml" | "yaml" | "properties")
        && ["application", "bootstrap"].iter().any(|p| {
            stem.strip_prefix(p)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('-'))
        })
}

/// A binding, function or binder name: an identifier that may be printed.
pub fn identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_IDENT_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        && name_is_printable(name)
}

// ---- build files ------------------------------------------------------------------------------

fn binder_of(artifact: &str) -> Option<Broker> {
    [
        ("kafka", Broker::Kafka),
        ("rabbit", Broker::RabbitMq),
        ("kinesis", Broker::Kinesis),
        ("pulsar", Broker::Pulsar),
        ("pubsub", Broker::PubSub),
        ("servicebus", Broker::ServiceBus),
        ("eventhubs", Broker::EventHubs),
    ]
    .into_iter()
    .find(|(word, _)| artifact.contains(word))
    .map(|(_, broker)| broker)
}

impl ScsBuild {
    fn add(&mut self, group: &str, artifact: &str) {
        let known_group = BINDER_GROUPS.iter().any(|g| {
            group
                .strip_prefix(g)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
        });
        let stream = artifact.starts_with("spring-cloud-stream")
            || artifact.starts_with("spring-cloud-starter-stream-")
            || (known_group
                && (artifact.ends_with("-stream-binder") || artifact.contains("-stream-binder-")));
        // Test binders, schema and tooling artifacts bring no binding of their own.
        if !stream || artifact.contains("test") {
            return;
        }
        self.stream = true;
        if artifact.contains("binder-")
            || artifact.contains("-binder")
            || artifact.contains("starter-stream-")
        {
            // `spring-cloud-stream-binder` alone is the SPI, no broker.
            match binder_of(artifact) {
                Some(broker) => {
                    self.binders.insert(broker);
                }
                None if artifact != "spring-cloud-stream-binder" => self.unknown_binder = true,
                None => {}
            }
        }
    }

    fn merge(&mut self, other: &ScsBuild) {
        self.stream |= other.stream;
        self.unknown_binder |= other.unknown_binder;
        self.binders.extend(other.binders.iter().copied());
    }
}

/// `text` without every `open .. close` region (an unterminated one drops the rest).
pub(crate) fn without_regions(text: &str, open: &str, close: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(open) {
        out.push_str(&rest[..start]);
        match rest[start..].find(close) {
            Some(end) => rest = &rest[start + end + close.len()..],
            None => return out,
        }
    }
    out.push_str(rest);
    out
}

fn element<'a>(block: &'a str, tag: &str) -> Option<&'a str> {
    let rest = block.split_once(&format!("<{tag}>"))?.1;
    Some(rest.split_once(&format!("</{tag}>"))?.0.trim())
}

/// A Gradle script without its comments and its `buildscript {}` blocks (the build's own
/// classpath, not the module's). Strings are kept whole: `'**/*.class'` opens no comment.
fn gradle_code(content: &str) -> String {
    let mut out = String::with_capacity(content.len());
    let mut chars = content.chars().peekable();
    // The open quote; brace depth; the depth a `buildscript {` was opened at.
    let (mut quote, mut depth, mut skipped) = (None, 0usize, None::<usize>);
    while let Some(c) = chars.next() {
        let keep = skipped.is_none();
        if let Some(open) = quote {
            if c == '\\' {
                let escaped = chars.next();
                if keep {
                    out.push(c);
                    out.extend(escaped);
                }
                continue;
            }
            // An unterminated string ends with its line.
            if c == open || c == '\n' {
                quote = None;
            }
        } else if c == '/' && chars.peek() == Some(&'/') {
            while chars.next_if(|n| *n != '\n').is_some() {}
            continue;
        } else if c == '/' && chars.next_if_eq(&'*').is_some() {
            let mut previous = ' ';
            for n in chars.by_ref() {
                if previous == '*' && n == '/' {
                    break;
                }
                previous = n;
            }
            out.push(' ');
            continue;
        } else if matches!(c, '\'' | '"') {
            quote = Some(c);
        } else if c == '{' {
            if keep && out.trim_end().ends_with("buildscript") {
                skipped = Some(depth);
            }
            depth += 1;
        } else if c == '}' {
            depth = depth.saturating_sub(1);
            if skipped == Some(depth) {
                skipped = None;
                continue;
            }
        }
        if skipped.is_none() {
            out.push(c);
        }
    }
    out
}

/// The Spring Cloud Stream dependencies of a `pom.xml` or Gradle build file. Only the file's
/// own dependencies: not `dependencyManagement`, a plugin, an exclusion, a test scope, a
/// Maven profile (which may be inactive) or a Gradle `buildscript`.
pub fn read_build(name: &str, content: &str) -> ScsBuild {
    let mut build = ScsBuild::default();
    if name == "pom.xml" {
        let mut text = without_regions(content, "<!--", "-->");
        for region in ["profiles", "dependencyManagement", "build", "exclusions"] {
            text = without_regions(&text, &format!("<{region}>"), &format!("</{region}>"));
        }
        for block in text.split("<dependency>").skip(1) {
            let block = block.split("</dependency>").next().unwrap_or("");
            if element(block, "scope") != Some("test") {
                if let Some(artifact) = element(block, "artifactId") {
                    build.add(element(block, "groupId").unwrap_or(""), artifact);
                }
            }
        }
        return build;
    }
    for line in gradle_code(content).lines() {
        let line = line.trim();
        if [
            "test",
            "androidTest",
            "integrationTest",
            "exclude",
            "mavenBom",
        ]
        .iter()
        .any(|p| line.starts_with(p))
        {
            continue;
        }
        for token in line.split(['\'', '"']) {
            let mut parts = token.split(':');
            if let (Some(group), Some(artifact)) = (parts.next(), parts.next()) {
                if group.contains('.') {
                    build.add(group, artifact);
                }
            }
        }
    }
    build
}

// ---- configuration files ------------------------------------------------------------------------

/// A destination value as it may be recorded: placeholder defaults under `policy`, then every
/// listed name and the literal text around its placeholders must be a printable name.
fn safe_destination(raw: &str, policy: PlaceholderDefaults) -> Destination {
    let masked = apply_placeholder_defaults(raw.trim(), policy);
    let names: Vec<&str> = masked.split(',').map(str::trim).collect();
    let safe = names.len() <= MAX_NAMES_PER_DESTINATION
        && names.iter().all(|n| {
            if !name_shaped(n) {
                return false;
            }
            let mut literal = String::new();
            let mut rest = *n;
            while let Some((before, after)) = rest.split_once("${") {
                literal.push_str(before);
                match after.split_once('}') {
                    Some((_, tail)) => rest = tail,
                    None => return false,
                }
            }
            literal.push_str(rest);
            let literal = literal.trim_matches(['.', '-', '_', ':', '/']);
            literal.is_empty() || constant_is_a_name("", literal)
        });
    if safe {
        Destination::Names(names.join(","))
    } else {
        Destination::Withheld
    }
}

/// A binding name as a configuration key spells it: Spring drops the `|` of a composed
/// function and the brackets of a quoted map key.
fn binding_key(raw: &str) -> Option<String> {
    let name: String = raw
        .chars()
        .filter(|c| !matches!(c, '|' | ',' | '[' | ']'))
        .collect();
    identifier(&name).then_some(name)
}

fn config_fact(key: &str, value: &str, policy: PlaceholderDefaults) -> Vec<Fact> {
    let value = value.trim();
    let ident = |v: &str| identifier(v).then(|| v.to_string());
    if matches!(
        key,
        "spring.cloud.function.definition" | "spring.cloud.stream.function.definition"
    ) {
        return value
            .split(';')
            .filter_map(|entry| {
                let parts: Vec<&str> = entry.split(['|', ',']).map(str::trim).collect();
                parts
                    .iter()
                    .all(|p| identifier(p))
                    .then(|| Fact::Definition(parts.iter().map(|p| p.to_string()).collect()))
            })
            .collect();
    }
    let Some(rest) = key.strip_prefix("spring.cloud.stream.") else {
        return Vec::new();
    };
    let fact = if let Some(binding) = rest.strip_prefix("function.bindings.") {
        // The new name is a configuration value that can become a topic: the stricter rule.
        binding_key(binding)
            .zip(ident(value).filter(|v| constant_is_a_name("", v)))
            .map(|(from, to)| Fact::Rename(from, to))
    } else if let Some(rest) = rest.strip_prefix("bindings.") {
        if let Some(binding) = rest.strip_suffix(".destination") {
            binding_key(binding).map(|b| Fact::Destination(b, safe_destination(value, policy)))
        } else {
            rest.strip_suffix(".binder")
                .and_then(binding_key)
                .zip(ident(value))
                .map(|(b, binder)| Fact::BindingBinder(b, binder))
        }
    } else if let Some(binder) = rest
        .strip_prefix("binders.")
        .and_then(|r| r.strip_suffix(".type"))
    {
        ident(binder).map(|b| Fact::BinderType(b, binder_type(value)))
    } else if matches!(rest, "default-binder" | "defaultBinder") {
        ident(value).map(Fact::DefaultBinder)
    } else {
        None
    };
    fact.into_iter().collect()
}

fn binder_type(name: &str) -> Option<Broker> {
    match name {
        "kstream" | "ktable" | "globalktable" => Some(Broker::Kafka),
        other => binder_of(other),
    }
}

fn yaml_documents(content: &str) -> Vec<String> {
    if !is_multi_document(content) {
        return vec![content.to_string()];
    }
    let mut documents = vec![String::new()];
    for line in content.lines() {
        if line == "---" || line.starts_with("--- ") {
            documents.push(String::new());
        } else if let Some(current) = documents.last_mut() {
            current.push_str(line);
            current.push('\n');
        }
    }
    documents.retain(|d| {
        d.lines()
            .any(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
    });
    documents
}

/// The Spring Cloud Stream settings of an `application*` / `bootstrap*` file. Every document of
/// a multi-document yaml is read. A document is a profile one when it carries a profile or
/// `spring.config.activate.*` condition, or comes from a `-profile` file.
pub fn read_config(
    file_name: &str,
    content: &str,
    policy: PlaceholderDefaults,
) -> Option<ScsConfig> {
    if !content.contains("spring") {
        return None;
    }
    let (stem, ext) = file_name.rsplit_once('.')?;
    let profile_file = stem.contains('-');
    let documents = if ext == "properties" {
        vec![content.to_string()]
    } else {
        yaml_documents(content)
    };
    let mut config = ScsConfig::default();
    for document in &documents {
        let mut registry = PropertyRegistry::new();
        if ext == "properties" {
            registry.ingest_properties_str(document);
        } else if registry.ingest_yaml_str(document).is_err() {
            continue;
        }
        let mut entries: Vec<(&str, &str)> = registry.raw_entries().collect();
        entries.sort_unstable();
        let profile = profile_file
            || entries.iter().any(|(k, _)| {
                *k == "spring.profiles"
                    || k.starts_with("spring.profiles[")
                    || k.starts_with("spring.config.activate.")
            });
        for (key, value) in entries {
            config.uses_stream |= key.starts_with("spring.cloud.stream.");
            for fact in config_fact(key, value, policy) {
                if config.facts.len() >= MAX_BINDINGS_PER_MODULE {
                    config.dropped = config.dropped.saturating_add(1);
                } else {
                    config.facts.push((profile, fact));
                }
            }
        }
    }
    (config.uses_stream || !config.facts.is_empty()).then_some(config)
}

// ---- modules ------------------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
struct Values {
    base: BTreeSet<Destination>,
    profile: BTreeSet<Destination>,
}

#[derive(Debug, Clone, Default)]
struct Module {
    build: ScsBuild,
    configured: bool,
    beans: BTreeSet<CompactStr>,
    destinations: BTreeMap<String, Values>,
    /// Composition parts -> listed by a default (non-profile) document.
    definitions: BTreeMap<Vec<String>, bool>,
    renames: BTreeMap<String, String>,
    binding_binders: BTreeMap<String, String>,
    binder_types: BTreeMap<String, Option<Broker>>,
    default_binder: Option<String>,
    /// A cap dropped something of this module.
    capped: bool,
    /// Configuration entries were dropped or not read: a destination may be missing.
    cut: bool,
    /// The module has functional beans that are not in `beans`.
    hidden_beans: bool,
}

/// What the graph could not read, over the whole workspace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScsStats {
    /// Functional beans of a Spring Cloud Stream module that nothing binds: several beans,
    /// no `spring.cloud.function.definition`, no configured destination.
    pub beans_unbound: usize,
    pub names_unresolved: usize,
    pub beans_unread: usize,
    pub files_capped: usize,
    pub sites_dropped: usize,
    pub modules_capped: usize,
    pub entries_dropped: usize,
    pub configs_unread: usize,
}

/// A site resolved to one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScsLink {
    /// Index into the sites given to [`ScsTable::resolve`].
    pub site: usize,
    pub producer: bool,
    pub topic: String,
    pub binding: String,
    pub heuristic: bool,
    pub broker: Option<Broker>,
}

/// Every file's contribution, grouped by module.
#[derive(Debug, Clone, Default)]
pub struct ScsTable {
    files: BTreeMap<PathBuf, ScsFile>,
    roots: Vec<PathBuf>,
    build_dirs: BTreeSet<PathBuf>,
    modules: BTreeMap<PathBuf, Module>,
    stats: ScsStats,
}

/// Whether the `<set>` of a `src/<set>` pair names a test source set: exactly `test`,
/// `tests` or `testFixtures`, or ending in `Test` (`integrationTest`) or `-test`
/// (`integration-test`).
fn is_test_source_set(set: &str) -> bool {
    matches!(set, "test" | "tests" | "testFixtures")
        || set.ends_with("Test")
        || set.ends_with("-test")
}

impl ScsTable {
    /// Sets (or, with `None`, clears) what `path` contributes. Call [`Self::rebuild`] once
    /// after a batch.
    pub fn set_file(&mut self, path: &Path, file: Option<ScsFile>) {
        match file {
            Some(file) => {
                self.files.insert(path.to_path_buf(), file);
            }
            None => {
                self.files.remove(path);
            }
        }
    }

    pub fn remove_files(&mut self, paths: &std::collections::HashSet<&Path>) {
        self.files.retain(|p, _| !paths.contains(p.as_path()));
    }

    /// The workspace roots: only the path under a root can name a test source set.
    pub fn set_roots(&mut self, roots: &[PathBuf]) {
        self.roots = roots.to_vec();
    }

    fn in_test_source_set(&self, path: &Path) -> bool {
        let relative = self
            .roots
            .iter()
            .filter_map(|root| path.strip_prefix(root).ok())
            .min_by_key(|rest| rest.as_os_str().len())
            .unwrap_or(path);
        let parts: Vec<&str> = relative
            .components()
            .filter_map(|c| match c {
                Component::Normal(n) => n.to_str(),
                _ => None,
            })
            .collect();
        parts
            .windows(2)
            .any(|w| w[0] == "src" && is_test_source_set(w[1]))
    }

    /// Source files with a binding site: folded again when a module's facts change.
    pub fn source_files(&self) -> impl Iterator<Item = &Path> {
        self.files
            .iter()
            .filter(|(_, f)| matches!(f, ScsFile::Source { .. }))
            .map(|(p, _)| p.as_path())
    }

    pub fn stats(&self) -> ScsStats {
        self.stats
    }

    fn module_dir(&self, path: &Path) -> Option<PathBuf> {
        if self.in_test_source_set(path) {
            return None;
        }
        let build = path
            .ancestors()
            .skip(1)
            .find(|d| self.build_dirs.contains(*d));
        // A subproject without a build file of its own is still its own module.
        let main = path
            .ancestors()
            .find(|a| a.ends_with("src/main"))
            .and_then(|a| a.parent()?.parent());
        // Both are ancestors of `path`: the longer one is the nearer.
        build
            .into_iter()
            .chain(main)
            .max_by_key(|d| d.as_os_str().len())
            .map(Path::to_path_buf)
    }

    pub fn rebuild(&mut self) {
        self.build_dirs = self
            .files
            .iter()
            .filter(|(p, f)| matches!(f, ScsFile::Build(_)) && !self.in_test_source_set(p))
            .filter_map(|(p, _)| p.parent().map(Path::to_path_buf))
            .collect();
        let mut modules: BTreeMap<PathBuf, Module> = BTreeMap::new();
        let mut stats = ScsStats::default();
        for (path, file) in &self.files {
            if !self.in_test_source_set(path) {
                match file {
                    ScsFile::Source {
                        unresolved,
                        beans_unread,
                        dropped,
                        ..
                    } => {
                        stats.names_unresolved += *unresolved as usize;
                        stats.beans_unread += *beans_unread as usize;
                        stats.files_capped += usize::from(*dropped > 0);
                        stats.sites_dropped += *dropped as usize;
                    }
                    ScsFile::UnreadConfig => stats.configs_unread += 1,
                    _ => {}
                }
            }
            let Some(dir) = self.module_dir(path) else {
                continue;
            };
            let module = modules.entry(dir).or_default();
            match file {
                ScsFile::Build(build) => module.build.merge(build),
                ScsFile::Source {
                    beans,
                    beans_unread,
                    dropped,
                    ..
                } => {
                    module.beans.extend(beans.iter().cloned());
                    module.hidden_beans |= *beans_unread > 0 || *dropped > 0;
                }
                ScsFile::Config(config) => stats.entries_dropped += module.add(config),
                ScsFile::UnreadConfig => module.cut = true,
            }
        }
        let declared: BTreeMap<PathBuf, ScsBuild> = modules
            .iter()
            .filter(|(dir, _)| self.build_dirs.contains(*dir))
            .map(|(dir, m)| (dir.clone(), m.build.clone()))
            .collect();
        for (dir, module) in &mut modules {
            if !self.build_dirs.contains(dir) {
                if let Some(build) = dir.ancestors().skip(1).find_map(|d| declared.get(d)) {
                    module.build = build.clone();
                }
            }
        }
        for module in modules.values() {
            stats.modules_capped += usize::from(module.capped);
            if module.gated() && module.definitions.is_empty() && !module.single_bean() {
                stats.beans_unbound += module
                    .beans
                    .iter()
                    .filter(|b| !module.configured_bean(b))
                    .count();
            }
        }
        self.modules = modules;
        self.stats = stats;
    }

    /// Canonical text of everything resolution depends on: equal text, equal links.
    pub fn digest(&self) -> String {
        format!("{:?}", self.modules)
    }

    /// Canonical lines for the snapshot fingerprint.
    pub fn canonical_lines_rooted(&self, roots: &[PathBuf]) -> Vec<String> {
        let mut lines: Vec<String> = self
            .files
            .iter()
            .map(|(path, file)| {
                format!(
                    "scs\t{}\t{file:?}",
                    crate::state::root_relative_path(path, roots, None)
                )
            })
            .collect();
        lines.sort_unstable();
        lines
    }

    /// The topics the sites of the source file at `path` stand for, in site order.
    pub fn resolve(&self, path: &Path, sites: &[ScsSite]) -> Vec<ScsLink> {
        let Some(module) = self.module_dir(path).and_then(|d| self.modules.get(&d)) else {
            return Vec::new();
        };
        let mut links = Vec::new();
        for (at, site) in sites.iter().enumerate() {
            match &site.kind {
                ScsSiteKind::Bean {
                    name,
                    inputs,
                    outputs,
                } if module.gated() => {
                    module.bean(at, name, *inputs, *outputs, &mut links);
                }
                ScsSiteKind::Bean { .. } => {}
                ScsSiteKind::Listener { binding } => {
                    module.link(at, false, binding, false, &mut links)
                }
                ScsSiteKind::SendTo { binding } => {
                    module.link(at, true, binding, false, &mut links)
                }
                ScsSiteKind::Bridge { target } => module.link(at, true, target, false, &mut links),
            }
        }
        links
    }
}

impl Module {
    /// How many configuration entries were dropped, by the file's cap or the module's.
    fn add(&mut self, config: &ScsConfig) -> usize {
        self.configured |= config.uses_stream;
        let mut dropped = config.dropped as usize;
        let mut entries: usize = self
            .destinations
            .values()
            .map(|v| v.base.len() + v.profile.len())
            .sum();
        for (profile, fact) in &config.facts {
            match fact {
                Fact::Destination(binding, destination) => {
                    if entries >= MAX_BINDINGS_PER_MODULE {
                        dropped += 1;
                        continue;
                    }
                    entries += 1;
                    let values = self.destinations.entry(binding.clone()).or_default();
                    let set = if *profile {
                        &mut values.profile
                    } else {
                        &mut values.base
                    };
                    if set.len() >= MAX_VALUES_PER_BINDING && !set.contains(destination) {
                        // This binding keeps its other values: nothing else is unknown.
                        self.capped = true;
                    } else {
                        set.insert(destination.clone());
                    }
                }
                Fact::Definition(parts) => {
                    *self.definitions.entry(parts.clone()).or_default() |= !profile;
                }
                Fact::Rename(from, to) => {
                    self.renames.insert(from.clone(), to.clone());
                }
                Fact::BindingBinder(binding, binder) => {
                    self.binding_binders.insert(binding.clone(), binder.clone());
                }
                Fact::BinderType(binder, broker) => {
                    self.binder_types.insert(binder.clone(), *broker);
                }
                Fact::DefaultBinder(binder) => self.default_binder = Some(binder.clone()),
            }
        }
        self.capped |= dropped > 0;
        self.cut |= dropped > 0;
        dropped
    }

    fn single_bean(&self) -> bool {
        self.beans.len() == 1 && !self.hidden_beans
    }

    fn gated(&self) -> bool {
        self.build.stream || self.configured
    }

    fn binding_name(&self, function: &str, direction: &str, index: u8) -> String {
        let name = format!("{function}-{direction}-{index}");
        self.renames.get(&name).cloned().unwrap_or(name)
    }

    fn configured_bean(&self, name: &str) -> bool {
        (0..=MAX_BINDING_INDEX).any(|i| {
            ["in", "out"].iter().any(|d| {
                self.destinations
                    .contains_key(&self.binding_name(name, d, i))
            })
        })
    }

    fn bean(&self, at: usize, name: &str, inputs: u8, outputs: u8, links: &mut Vec<ScsLink>) {
        // `(function name of the binding, takes the input, gives the output, weak)`.
        let mut roles: Vec<(String, bool, bool, bool)> = Vec::new();
        if !self.definitions.is_empty() {
            for (parts, in_base) in &self.definitions {
                let first = parts.first().is_some_and(|p| p == name);
                let last = parts.last().is_some_and(|p| p == name);
                if first || last {
                    roles.push((parts.concat(), first, last, !in_base));
                }
            }
        } else if self.single_bean() {
            roles.push((name.to_string(), true, true, false));
        } else if self.configured_bean(name) {
            roles.push((name.to_string(), true, true, true));
        }
        for (function, takes, gives, weak) in roles {
            for (producer, direction, arity, wanted) in
                [(false, "in", inputs, takes), (true, "out", outputs, gives)]
            {
                if !wanted || arity == 0 {
                    continue;
                }
                for index in 0..=MAX_BINDING_INDEX {
                    let binding = self.binding_name(&function, direction, index);
                    // Past the declared arity (`KStream[]` outputs) only configured ones.
                    if index < arity || self.destinations.contains_key(&binding) {
                        self.link(at, producer, &binding, weak, links);
                    }
                }
            }
        }
    }

    fn broker(&self, binding: &str) -> Option<Broker> {
        if let Some(binder) = self
            .binding_binders
            .get(binding)
            .or(self.default_binder.as_ref())
        {
            return match self.binder_types.get(binder) {
                Some(declared) => *declared,
                None => binder_type(binder),
            };
        }
        let mut declared = self.binder_types.values();
        if let Some(first) = declared.next() {
            return first.filter(|_| declared.all(|b| b == first));
        }
        match (self.build.binders.len(), self.build.unknown_binder) {
            (1, false) => self.build.binders.first().copied(),
            _ => None,
        }
    }

    fn link(&self, at: usize, producer: bool, binding: &str, weak: bool, links: &mut Vec<ScsLink>) {
        let mut topics: Vec<(String, bool)> = Vec::new();
        // A visible placeholder nothing sets: unresolved, never the binding name.
        let unreadable = || format!("${{scs.unreadable.{binding}}}");
        // The framework default. Not `exact`: a destination may come from outside the
        // module (environment, command line, config server). In a cut module it may be
        // in what was not read.
        let default = || {
            if self.cut {
                unreadable()
            } else {
                binding.to_string()
            }
        };
        match self.destinations.get(binding) {
            None => topics.push((default(), true)),
            Some(values) => {
                let all: BTreeSet<&Destination> =
                    values.base.iter().chain(&values.profile).collect();
                let certain = !self.cut && values.base.len() == 1 && all.len() == 1;
                for destination in &all {
                    match destination {
                        Destination::Names(names) => topics
                            .extend(names.split(',').map(|n| (n.to_string(), !certain || weak))),
                        Destination::Withheld => topics.push((unreadable(), true)),
                    }
                }
                if values.base.is_empty() {
                    topics.push((default(), true));
                }
            }
        }
        topics.sort();
        topics.dedup_by(|a, b| a.0 == b.0);
        let broker = self.broker(binding);
        // Only this site's own links (the tail) can repeat.
        let first = links
            .iter()
            .rposition(|l| l.site != at)
            .map_or(0, |i| i + 1);
        for (topic, heuristic) in topics {
            let link = ScsLink {
                site: at,
                producer,
                topic,
                binding: binding.to_string(),
                heuristic: heuristic || weak,
                broker,
            };
            if !links[first..].contains(&link) {
                links.push(link);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(name: &str, text: &str) -> Option<ScsFile> {
        read_config(name, text, PlaceholderDefaults::Strip).map(ScsFile::Config)
    }

    fn bean(name: &str, inputs: u8, outputs: u8) -> ScsSite {
        ScsSite {
            line: 1,
            line_end: 1,
            kind: ScsSiteKind::Bean {
                name: name.into(),
                inputs,
                outputs,
            },
        }
    }

    fn table(files: Vec<(&str, Option<ScsFile>)>) -> ScsTable {
        let mut table = ScsTable::default();
        for (path, file) in files {
            table.set_file(Path::new(path), file);
        }
        table.rebuild();
        table
    }

    fn source(sites: &[ScsSite]) -> Option<ScsFile> {
        ScsFile::from_source(&ScsSource {
            sites: sites.to_vec(),
            ..ScsSource::default()
        })
    }

    #[test]
    fn pom_gate_ignores_management_test_scope_and_plugins() {
        let managed = "<project><dependencyManagement><dependencies><dependency>\
            <artifactId>spring-cloud-stream-binder-kafka</artifactId></dependency></dependencies>\
            </dependencyManagement><dependencies><dependency>\
            <artifactId>spring-cloud-stream-test-binder</artifactId></dependency><dependency>\
            <artifactId>spring-cloud-stream</artifactId><scope>test</scope></dependency>\
            <!-- <dependency><artifactId>spring-cloud-stream</artifactId></dependency> -->\
            </dependencies></project>";
        assert!(!read_build("pom.xml", managed).stream);
        let real = "<dependencies><dependency><artifactId>spring-cloud-stream-binder-rabbit\
            </artifactId></dependency></dependencies>";
        let build = read_build("pom.xml", real);
        assert!(build.stream);
        assert_eq!(
            build.binders.into_iter().collect::<Vec<_>>(),
            [Broker::RabbitMq]
        );
        let gradle = "dependencies {\n  testImplementation 'org.springframework.cloud:spring-cloud-stream'\n}\n";
        assert!(!read_build("build.gradle", gradle).stream);
        let gradle =
            "implementation(\"org.springframework.cloud:spring-cloud-starter-stream-kafka\")\n";
        assert!(read_build("build.gradle.kts", gradle).stream);
    }

    #[test]
    fn profile_never_wins_silently_and_modules_do_not_leak() {
        let base = "spring:\n  cloud:\n    stream:\n      bindings:\n        up-in-0:\n          destination: words\n";
        let prod = "spring.cloud.stream.bindings.up-in-0.destination=words-prod\n";
        let other = "spring.cloud.stream.bindings.up-in-0.destination=elsewhere\n";
        let sites = [bean("up", 1, 0)];
        let t = table(vec![
            ("/w/a/pom.xml", Some(ScsFile::Build(ScsBuild::default()))),
            (
                "/w/a/src/main/resources/application.yml",
                config("application.yml", base),
            ),
            ("/w/a/src/main/java/A.java", source(&sites)),
            (
                "/w/a/src/test/resources/application.properties",
                config("application.properties", other),
            ),
            ("/w/b/pom.xml", Some(ScsFile::Build(ScsBuild::default()))),
            (
                "/w/b/src/main/resources/application.properties",
                config("application.properties", other),
            ),
        ]);
        let links = t.resolve(Path::new("/w/a/src/main/java/A.java"), &sites);
        let got: Vec<(&str, bool)> = links
            .iter()
            .map(|l| (l.topic.as_str(), l.heuristic))
            .collect();
        assert_eq!(got, [("words", false)]);
        assert!(t
            .resolve(Path::new("/w/a/src/test/java/A.java"), &sites)
            .is_empty());

        let t = table(vec![
            ("/w/a/pom.xml", Some(ScsFile::Build(ScsBuild::default()))),
            (
                "/w/a/src/main/resources/application.yml",
                config("application.yml", base),
            ),
            (
                "/w/a/src/main/resources/application-prod.properties",
                config("application-prod.properties", prod),
            ),
        ]);
        let links = t.resolve(Path::new("/w/a/src/main/java/A.java"), &sites);
        // No bean recorded for the module: bound through its configured destination.
        let got: Vec<(&str, bool)> = links
            .iter()
            .map(|l| (l.topic.as_str(), l.heuristic))
            .collect();
        assert_eq!(got, [("words", true), ("words-prod", true)]);
    }

    #[test]
    fn definition_composition_defaults_and_unbound_beans() {
        let sites = [bean("up", 1, 1), bean("echo", 1, 1), bean("idle", 1, 0)];
        let gate = Some(ScsFile::Build(read_build(
            "build.gradle",
            "implementation 'org.springframework.cloud:spring-cloud-stream-binder-kafka'",
        )));
        let path = Path::new("/w/m/src/main/java/A.java");
        let t = table(vec![
            ("/w/m/build.gradle", gate.clone()),
            ("/w/m/src/main/java/A.java", source(&sites)),
            (
                "/w/m/src/main/resources/application.yml",
                config("application.yml", "spring:\n  cloud:\n    function:\n      definition: up|echo\n    stream:\n      bindings:\n        up|echo-in-0:\n          destination: a,b\n"),
            ),
        ]);
        let got: Vec<(usize, bool, String, bool, Option<Broker>)> = t
            .resolve(path, &sites)
            .into_iter()
            .map(|l| (l.site, l.producer, l.topic, l.heuristic, l.broker))
            .collect();
        let kafka = Some(Broker::Kafka);
        assert_eq!(
            got,
            [
                (0, false, "a".to_string(), false, kafka),
                (0, false, "b".to_string(), false, kafka),
                (1, true, "upecho-out-0".to_string(), true, kafka),
            ]
        );
        // Several beans, no definition, nothing configured: nothing bound, all counted.
        let t = table(vec![
            ("/w/m/build.gradle", gate),
            ("/w/m/src/main/java/A.java", source(&sites)),
        ]);
        assert!(t.resolve(path, &sites).is_empty());
        assert_eq!(t.stats().beans_unbound, 3);
    }

    #[test]
    fn ungated_module_and_unreadable_destination() {
        let sites = [bean("up", 1, 1)];
        let path = Path::new("/w/m/src/main/java/A.java");
        let t = table(vec![
            ("/w/m/pom.xml", Some(ScsFile::Build(ScsBuild::default()))),
            ("/w/m/src/main/java/A.java", source(&sites)),
        ]);
        assert!(t.resolve(path, &sites).is_empty());
        // Built at runtime: never key-shaped literals in the source.
        let url = ["amqp://user:", "pw-canary", "@host/x"].concat();
        let weak = ["hunter2", "-prod"].concat();
        let text = format!(
            "spring.cloud.stream.bindings.up-in-0.destination={url}\n\
             spring.cloud.stream.bindings.up-out-0.destination=${{OUT:{weak}}}\n\
             spring.cloud.stream.kafka.binder.jaas.options.password={weak}\n"
        );
        let file = config("application.properties", &text);
        let debug = format!("{file:?}").to_ascii_lowercase();
        assert!(
            !debug.contains("canary") && !debug.contains("hunter2"),
            "{debug}"
        );
        let t = table(vec![(
            "/w/m/src/main/resources/application.properties",
            file,
        )]);
        let topics: Vec<String> = t
            .resolve(path, &sites)
            .into_iter()
            .map(|l| l.topic)
            .collect();
        assert_eq!(topics, ["${scs.unreadable.up-in-0}", "${OUT}"]);
    }

    #[test]
    fn a_subproject_without_a_build_file_is_its_own_module() {
        let sites = [bean("charge", 1, 0)];
        let billing = "spring.cloud.stream.bindings.charge-in-0.destination=billing-topic\n";
        let files = |root: &str| {
            vec![
                (
                    "/w/build.gradle",
                    Some(ScsFile::Build(read_build("build.gradle", root))),
                ),
                (
                    "/w/billing/src/main/resources/application.properties",
                    config("application.properties", billing),
                ),
                ("/w/billing/src/main/java/B.java", source(&sites)),
                ("/w/shipping/src/main/java/S.java", source(&sites)),
            ]
        };
        let topics = |t: &ScsTable, path: &str| -> Vec<(String, bool)> {
            t.resolve(Path::new(path), &sites)
                .into_iter()
                .map(|l| (l.topic, l.heuristic))
                .collect()
        };
        let t = table(files("plugins { id 'java' }\n"));
        assert_eq!(
            topics(&t, "/w/billing/src/main/java/B.java"),
            [("billing-topic".to_string(), false)]
        );
        assert_eq!(topics(&t, "/w/shipping/src/main/java/S.java"), []);
        // The root really declares the dependency: shipping is gated, still unconfigured.
        let t = table(files(
            "implementation 'org.springframework.cloud:spring-cloud-stream'\n",
        ));
        assert_eq!(
            topics(&t, "/w/shipping/src/main/java/S.java"),
            [("charge-in-0".to_string(), true)]
        );
    }

    #[test]
    fn only_the_path_under_a_root_names_a_test_source_set() {
        let sites = [bean("up", 1, 0)];
        let root = "/home/u/src/contest-shop/src/my-test/repo";
        let mut t = ScsTable::default();
        t.set_roots(&[PathBuf::from(root)]);
        t.set_file(
            &Path::new(root).join("pom.xml"),
            Some(ScsFile::Build(read_build(
                "pom.xml",
                "<dependency><artifactId>spring-cloud-stream</artifactId></dependency>",
            ))),
        );
        t.set_file(
            &Path::new(root).join("src/main/java/A.java"),
            source(&sites),
        );
        t.rebuild();
        let links = |rest: &str| t.resolve(&Path::new(root).join(rest), &sites).len();
        assert_eq!(links("src/main/java/A.java"), 1);
        assert_eq!(links("src/latest-shop/A.java"), 1);
        assert_eq!(links("src/contest/A.java"), 1);
        for set in [
            "test",
            "tests",
            "testFixtures",
            "integrationTest",
            "integration-test",
        ] {
            assert_eq!(links(&format!("src/{set}/java/A.java")), 0, "{set}");
        }
    }

    #[test]
    fn a_cut_or_unread_configuration_never_falls_back_to_the_default_name() {
        // Sorted keys: `b0000..b1023` fill the cap, `up-in-0` is cut.
        let mut text: String = (0..1030)
            .map(|i| format!("spring.cloud.stream.bindings.b{i:04}-in-0.destination=t\n"))
            .collect();
        text.push_str("spring.cloud.stream.bindings.up-in-0.destination=big-up\n");
        let sites = [bean("up", 1, 0)];
        let java = Path::new("/w/m/src/main/java/A.java");
        let yml = "/w/m/src/main/resources/application.properties";
        let topics = |t: &ScsTable| -> Vec<(String, bool)> {
            t.resolve(java, &sites)
                .into_iter()
                .map(|l| (l.topic, l.heuristic))
                .collect()
        };
        let source_file = || ("/w/m/src/main/java/A.java", source(&sites));
        let t = table(vec![
            source_file(),
            (yml, config("application.properties", &text)),
        ]);
        let unresolved = [("${scs.unreadable.up-in-0}".to_string(), true)];
        assert_eq!(topics(&t), unresolved);
        assert_eq!(t.stats().entries_dropped, 7);
        assert_eq!(t.stats().modules_capped, 1);
        let gate = || {
            Some(ScsFile::Build(read_build(
                "build.gradle",
                "implementation 'org.springframework.cloud:spring-cloud-stream'",
            )))
        };
        let t = table(vec![
            source_file(),
            ("/w/m/build.gradle", gate()),
            (yml, Some(ScsFile::UnreadConfig)),
        ]);
        assert_eq!(topics(&t), unresolved);
        assert_eq!(t.stats().configs_unread, 1);
        // A destination that was read stays, but is not certain.
        let t = table(vec![
            source_file(),
            (yml, Some(ScsFile::UnreadConfig)),
            (
                "/w/m/src/main/resources/application.yml",
                config(
                    "application.yml",
                    "spring.cloud.stream.bindings.up-in-0.destination: words\n",
                ),
            ),
        ]);
        assert_eq!(topics(&t), [("words".to_string(), true)]);
    }

    #[test]
    fn a_hidden_bean_means_no_bean_is_the_only_one() {
        let sites = [bean("up", 1, 0)];
        let hidden = ScsFile::from_source(&ScsSource {
            beans_unread: 2,
            dropped: 3,
            ..ScsSource::default()
        });
        let t = table(vec![
            (
                "/w/m/build.gradle",
                Some(ScsFile::Build(read_build(
                    "build.gradle",
                    "implementation 'org.springframework.cloud:spring-cloud-stream'",
                ))),
            ),
            ("/w/m/src/main/java/A.java", source(&sites)),
            ("/w/m/src/main/java/B.java", hidden),
        ]);
        assert!(t
            .resolve(Path::new("/w/m/src/main/java/A.java"), &sites)
            .is_empty());
        let s = t.stats();
        assert_eq!(
            (
                s.beans_unbound,
                s.beans_unread,
                s.files_capped,
                s.sites_dropped
            ),
            (1, 2, 1, 3)
        );
    }

    #[test]
    fn only_a_real_binder_dependency_of_the_module_gates() {
        let gate = |name: &str, text: &str| read_build(name, text).stream;
        let dependency = "implementation 'org.springframework.cloud:spring-cloud-stream'";
        let plugin = "buildscript {\n  dependencies {\n    classpath 'org.springframework.cloud:spring-cloud-stream-gradle-plugin:1'\n  }\n}\n";
        assert!(!gate("build.gradle", plugin));
        assert!(!gate(
            "build.gradle",
            &format!("/* old:\n  {dependency}\n*/\n")
        ));
        assert!(!gate("build.gradle", &format!("x() // {dependency}\n")));
        // A glob or a URL in a string opens no comment, and the block ends where it ends.
        assert!(gate(
            "build.gradle",
            &format!("{plugin}exclude('**/*.class')\nurl 'https://repo'\n{dependency}\n")
        ));
        assert!(!gate(
            "pom.xml",
            "<profiles><profile><dependencies><dependency><artifactId>spring-cloud-stream\
             </artifactId></dependency></dependencies></profile></profiles>"
        ));
        let pom = |group: &str, artifact: &str| {
            gate(
                "pom.xml",
                &format!(
                    "<dependency><groupId>{group}</groupId><artifactId>{artifact}</artifactId></dependency>"
                ),
            )
        };
        assert!(!pom("com.acme", "acme-stream-binder"));
        assert!(!pom("org.springframeworkx", "acme-stream-binder"));
        assert!(!gate(
            "build.gradle",
            "implementation 'com.acme:x-stream-binder-y:1'"
        ));
        assert!(pom(
            "com.azure.spring",
            "spring-cloud-azure-stream-binder-eventhubs"
        ));
        assert!(pom(
            "com.google.cloud",
            "spring-cloud-gcp-pubsub-stream-binder"
        ));
        assert!(pom(
            "org.springframework.pulsar",
            "spring-pulsar-spring-cloud-stream-binder"
        ));
    }

    #[test]
    fn a_document_without_a_profile_condition_is_a_default_one() {
        let text = "spring.cloud.stream.bindings.a-in-0.destination: first\n---\nspring.cloud.stream.bindings.up-in-0.destination: second\n";
        let sites = [bean("up", 1, 0)];
        let t = table(vec![(
            "/w/m/src/main/resources/application.yml",
            config("application.yml", text),
        )]);
        let links = t.resolve(Path::new("/w/m/src/main/java/A.java"), &sites);
        let got: Vec<(&str, bool)> = links
            .iter()
            .map(|l| (l.topic.as_str(), l.heuristic))
            .collect();
        // No recorded bean: bound through its configured destination, hence heuristic; the
        // default binding name is not added beside a default value.
        assert_eq!(got, [("second", true)]);
        let t = table(vec![
            (
                "/w/m/src/main/resources/application.yml",
                config("application.yml", text),
            ),
            ("/w/m/src/main/java/A.java", source(&sites)),
        ]);
        let links = t.resolve(Path::new("/w/m/src/main/java/A.java"), &sites);
        let got: Vec<(&str, bool)> = links
            .iter()
            .map(|l| (l.topic.as_str(), l.heuristic))
            .collect();
        assert_eq!(got, [("second", false)]);
    }

    #[test]
    fn the_module_cap_is_counted_and_build_files_reload() {
        let text: String = (0..1025)
            .map(|i| format!("spring.cloud.stream.bindings.b{i}-in-0.destination=t\n"))
            .collect();
        let t = table(vec![
            ("/w/m/pom.xml", Some(ScsFile::Build(ScsBuild::default()))),
            (
                "/w/m/src/main/resources/application.properties",
                config("application.properties", &text),
            ),
        ]);
        assert_eq!(t.stats().modules_capped, 1);
        // One default value and nine profile ones: the ninth profile value is dropped, counted.
        let many: String = (0..10)
            .map(|i| {
                let on = if i == 0 {
                    String::new()
                } else {
                    format!("spring.config.activate.on-profile: p{i}\n")
                };
                format!("---\n{on}spring.cloud.stream.bindings.up-in-0.destination: t{i}\n")
            })
            .collect();
        let sites = [bean("up", 1, 0)];
        let t = table(vec![(
            "/w/m/src/main/resources/application.yml",
            config("application.yml", &many),
        )]);
        assert_eq!(t.stats().modules_capped, 1);
        let links = t.resolve(Path::new("/w/m/src/main/java/A.java"), &sites);
        assert!(
            links.iter().all(|l| l.heuristic) && links.len() == 9,
            "{links:?}"
        );
        for name in ["pom.xml", "build.gradle", "build.gradle.kts"] {
            let path = Path::new("/w/m").join(name);
            assert!(crate::FileWatcherService::is_relevant_path(&path), "{name}");
        }
        assert!(!crate::FileWatcherService::is_relevant_path(Path::new(
            "/w/m/other.xml"
        )));
    }
}
