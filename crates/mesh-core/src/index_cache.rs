//! Persistent, content-hash-keyed cache of parsed per-file extraction results (P2
//! step 3.2), backed by SQLite in WAL mode (Commandment 7's audit db convention, mode
//! `0600`). Since 8.0.0 there is one database per Git repository, at
//! `~/.cache/mesh-mcp/workspaces/<cache_family_id>/index-cache.db`
//! ([`crate::identity::cache_family_id`]), shared by every worktree and config file of that
//! repository; a workspace outside Git keeps its own directory named by
//! [`crate::socket::workspace_id`]. The file outlives an upgrade, but a
//! record is only ever read back by the binary version that wrote it (the version is part
//! of every key); rows of a version no longer running age out through LRU eviction.
//!
//! The cache stores whatever a caller serializes for one file (`mesh-server`'s
//! `WorkspaceIndexer` uses it for `mesh_parsers::FileIndex`, the AST-decapitated,
//! tree-sitter-derived per-file fragment, with root-relative node paths) under a key folding
//! together every input that fragment depends on: binary version, the file's root-relative
//! path, content hash, `RepoId` and a caller-supplied extraction config fingerprint. An
//! unchanged file rescanned under an unchanged config on a later cold start is then a single
//! indexed SQLite lookup instead of a full tree-sitter re-parse.
//!
//! Deliberately does *not* know about `NodeId`: `NodeId`s are assigned sequentially while
//! folding files into the `ContractGraph` in sorted crawl order (idempotence invariant I1),
//! not derived from content, so they are never stable across an incremental add/remove
//! elsewhere in the workspace. Caching the pre-numbering per-file fragment sidesteps that
//! entirely — global `NodeId`s are still (re-)assigned fresh on every fold, cache hit or not.
//!
//! **Size bound.** Every database has a byte quota (`[cache] max_size_mb`, 2048 by
//! default). It is checked when the database is opened and after every [`put_batch`] that
//! wrote more than [`QUOTA_CHECK_MIN_WRITES`] entries (or left database + WAL over quota, a
//! stat-only check). Over quota, the least recently used
//! entries are deleted in batches of [`EVICTION_BATCH`] until the live data fits in 80 % of
//! the quota, then `PRAGMA incremental_vacuum` returns the freed pages to the filesystem.
//! Recency lives in a narrow side table (`file_index_access`) rather than in the payload row:
//! bumping a timestamp inside a ~1 KB payload row rewrites that row's whole page, so a warm
//! boot touching every entry would rewrite the whole database into the WAL.
//!
//! [`put_batch`]: PersistentIndexCache::put_batch

use ring::digest::{Context, SHA256};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use thiserror::Error;

use crate::types::RepoId;

#[derive(Debug, Error)]
pub enum IndexCacheError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Marker file of a repository's shared cache directory (8.0.0), holding its canonical
/// common Git directory.
pub const FAMILY_MARKER: &str = "family_common_dir";

/// The directory under `workspaces/` a workspace's cache lives in
/// ([`PersistentIndexCache::cache_dir_id`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheDirId {
    /// Shared by every worktree of one Git repository.
    Family { id: String, common_dir: PathBuf },
    /// Outside Git: this workspace's own directory, as in 7.x.
    Workspace { id: String },
}

impl CacheDirId {
    pub fn id(&self) -> &str {
        match self {
            Self::Family { id, .. } | Self::Workspace { id } => id,
        }
    }
}

/// One cache row's (key, serialized payload) pair, as written by `put_batch` and produced by
/// a caller's own cache-miss extraction.
pub type CacheEntry = ([u8; 32], Vec<u8>);

/// Bumped whenever the cached payload's meaning or the on-disk layout changes. Folded into
/// every cache key (so an old row never matches again) and stored as `PRAGMA user_version`
/// (so a database written by another layout is dropped and recreated on open instead of
/// being migrated — this is a disposable cache).
/// v2: pattern / AsyncAPI / OpenAPI nodes carry their real declaration line instead
/// of a placeholder `1`.
/// v3: one database per workspace, `file_index_access.last_accessed_at` LRU side table,
/// `auto_vacuum = INCREMENTAL`.
/// v4: `file_index_access.payload_rowid`, the LRU tie-breaker.
/// v5: TypeScript module imports attached once to top-level declarations, bare
/// packages kept (7.0.1).
/// v6: TypeScript top-level functions/enums/types/consts, re-exports, TSX grammar,
/// method-level gRPC calls, every method decorator.
/// v7: TypeScript event producers/consumers registered; topic keys normalized.
/// v8: TypeScript client-field bindings per class (`#field=Service`) and calls through
/// inherited fields (`^Base#field.method`).
/// v9: TypeScript `Module` node for a file with imports and no declaration.
/// v10: JavaScript grammar for `.js/.jsx/.mjs/.cjs`, CommonJS/dynamic imports,
/// ambient declarations, namespaces, default and CommonJS export declarations.
/// v11: gRPC handler records end in `|~` when the method argument was not written
/// (7.1.9), so "declared as" never invents a method.
/// v12: one database per repository (`workspaces/<cache_family_id>/`), shared by its
/// worktrees; keys hold the root-relative path and the path-derived extraction context,
/// payloads store root-relative node paths (8.0.0).
/// v13: `FileIndex::calls` (9.0 calls layer: callables, call sites, injections, imports,
/// type heritage), and TypeScript producers / consumers registered on their call-site node.
/// v14: Java, Go and Python call facts (`CallReceiver::Namespace`, `TypeFact::methods`).
/// v15: parameters and locals no longer give Python / Go calls on a module or package of the
/// same name, `CallReceiver::InheritedField`, `FileIndex::calls_skipped_path`.
/// v16: broker-qualified topic keys (9.0 T7): `FileIndex::producer_brokers` /
/// `consumer_brokers`, the broker each producer / consumer is statically known to talk to.
/// v17: SQL producers and consumers (9.0 T5, on top of T7's 16): `.sql` files and the SQL string
/// literals of TypeScript / JavaScript, Go, Java and Python files register `EventStream` nodes;
/// `FileIndex::sql_unresolved` / `sql_capped`.
/// v18: in-process buses and schedules (9.0 T4): `NodeKind::Schedule`, `Broker::InProc`,
/// `EventStream` nodes for NestJS EventEmitter2 / CQRS and Spring application events,
/// `FileIndex::inproc_capped`.
/// v19: config-driven topics (9.0 T6, on top of T4's 18): a producer / consumer topic read from
/// configuration is recorded as a `${key}` / `${key:default}` placeholder (TypeScript
/// `process.env` / `ConfigService`, Go `os.Getenv` / viper, Python `os.environ`, Java `@Value`),
/// resolved when the index is folded; the extractors no longer record the env key itself as a
/// Go / Python topic.
/// v20: JVM brokers in Java (9.0 T8a): RabbitMQ, JMS, SQS / SNS, Redis, NATS and Pub/Sub
/// listeners, producers and consumers (`EventStream` call-site nodes, `Broker::Jms`),
/// `FileIndex::jvm_brokers_capped`.
/// v21: enum-member queue names (9.0 T14, after T8a's 20): a BullMQ / Bull queue named by an
/// imported `Enum.MEMBER` is a `FileIndex::member_sites` entry resolved by declaration against the
/// workspace's string constants when the index is folded (`FileIndex::member_imports`,
/// `FileIndex::const_capped`).
/// v22: a constant a queue name must not be (a token, a URL, a password-shaped value, a member named
/// like a credential) is no longer recorded in a TypeScript / JavaScript file's `$` records, so it
/// cannot reach this cache (9.0 T14 review).
/// v23: Go brokers (9.0 T8b, after the T14 review's 22): RabbitMQ, NATS, Redis, SQS / SNS and
/// Pub/Sub producers and consumers in Go (`EventStream` call-site nodes),
/// `FileIndex::go_brokers_capped`.
/// v24: Python brokers (9.0 T8c, after T8b's 23): RabbitMQ, Redis, NATS, SQS / SNS, Pub/Sub and
/// Kafka-gap producers and consumers (`EventStream` call-site nodes), the broker of the Kafka calls
/// whose client is bound in the file, `FileIndex::py_brokers_capped`.
/// v25: Celery import gate (9.0 T15): a Python `@task` / `@x.task` consumer or `.delay()` producer
/// is read only when the file's parsed imports bring Celery in; a Locust `@task` no longer is a
/// consumer.
/// v26: payload facts (9.0 T11): the payload type of TypeScript / JavaScript and Java producer and
/// consumer sites where it is statically visible, and the fields of the types each file declares
/// (`FileIndex::payload`; names, declared types and lines, never a value).
/// v27: declared producer calls (9.0 T14b, after T11's 26): calls of a helper
/// `[[engines.contracts.producer_calls]]` names register `EventStream` / `Queue` call-site nodes
/// and `FileIndex::member_sites`, `FileIndex::declared_unread` / `declared_capped`; the
/// declaration is part of the config fingerprint.
/// v28: C# brokers (9.0 T8d, after T14b's 27): MassTransit, NServiceBus and Azure Service Bus
/// producers and consumers in C# (`EventStream` call-site nodes, `[ServiceBusTrigger]` owners),
/// sites whose bus the file does not show stay without a broker, `FileIndex::cs_brokers_capped`.
/// v29: SQL data-modifying CTE (9.0 T19, after T8d's 28): a host literal that begins with a CTE
/// head (`WITH name AS (..) INSERT INTO outbox ..`) is scanned for its outbox insert.
/// v30: Java Kafka producers by receiver type (9.0 T21, after T19's 29): a `send` on a variable
/// typed `KafkaTemplate` / `KafkaOperations` / `KafkaProducer` is a producer under any name, a
/// `kafka`-named variable of another type is not, `new ProducerRecord<>("t", ..)` and a send in a
/// constructor are read, a commented-out call is not.
/// v31: one rule for the default of a `${KEY:default}` topic (9.0 T23, after T21's 30): every
/// broker and language strips it (Kafka kept a plain-shaped one), `[engines.contracts]
/// placeholder_defaults = "keep"` opts in; the key is part of the config fingerprint.
/// v32: Axon Framework (9.0 T27, after T23's 31): Java and Kotlin command and event handlers,
/// `apply(..)` and gateway / event-bus sends, in-process channels named by the message class.
/// v33: Spring Cloud Stream binding sites (9.0 T28): `FileIndex` gained `scs`.
/// v34: MediatR notifications in C# (9.0 T29): `FileIndex` gained `mediatr`.
/// v35: collection-typed Axon arguments and C# `using` aliases no longer name an event (review of v32 and v34).
/// v36: Kafka Streams sources and sinks (9.0 T30): `StreamsBuilder.stream` / `table` /
/// `globalTable` and `KStream.to` / `through` in Java and Kotlin.
/// v37: a credential-looking literal is no longer a topic name (9.0 T31).
/// v38: a Kafka Streams `Owner.NAME` whose owner name a file declares twice resolves nothing (9.0 T32).
/// v39: Celery tasks on an app imported from another file (9.0 T33): `FileIndex` gained `celery`.
/// v40: no topic for an email address, a generic Python `send` / `publish` without a broker import, or a Spring lifecycle event (L18, L19).
/// v41: the legacy Spring Cloud Stream `source.output().send(..)` producer on a `Source` / `Processor` (ticket 73); the same ticket changed `is_test_path` (a directory under `src/main/<jvm source root>/` is production).
/// v42: Python `CFG["section"]["key"]` topics read from a `configparser` mapping are the placeholder `${section.key}` (ticket 71); `.ini` files are read as configuration values.
/// v43: Spring Kafka `send(record)` through a same-class helper, `DeadLetterPublishingRecoverer` destinations, and no site for a class whose stereotype is commented out (ticket 72).
/// v44: a Spring Kafka `send` topic read from a block-scoped local is the local only where it is in scope (a same-named local of a sibling block or declared later no longer hides the field), a `@Value` field is read from an anonymous class of the same class, and a dead-letter destination search cut by its node cap counts the file in `files_jvm_brokers_capped` (ticket 78).
/// v45: the C# `AddDomainEvent` convention is also bound by a MediatR notification handler elsewhere in its repository (ticket 81), where no manifest of the repository names MediatR: `MediatrSource` gained `handler`, project files carry their repository.
/// v46: a Python name the calling function binds itself no longer reads the module's value (its lone name-shaped, non-credential string literal where a topic is named, else no topic); a triple-quoted string keeps no stray quotes; a credential-named Python constant is no topic (ticket 79). Two-argument sends read a local as the topic only when its own name says topic; a credential word in a constant's name no longer drops a name ending in a topic word.
/// v47: a C# class named `*Projector` consumes the event of each of its `When(E)` methods, gated like the `AddDomainEvent` convention (ticket 83).
/// v48: a contract pattern's `file_pattern` accepts brace and comma lists (`*.{ts,tsx}`), which matched no file before (ticket 90).
/// v49: a contract pattern with a fixed `topic` binds every match to that topic (ticket 92).
/// v50: Python call sites on a local or a parameter named by an `[[engines.calls.dispatch]]` rule (`CallReceiver::Local`, ticket 93); without a rule the facts are unchanged.
/// v51: `[[engines.calls.mark]]` entry and sink callables join the calls layer (ticket 94); without a rule the facts and the layer are unchanged.
/// v52: `[[engines.calls.dispatch]]` argument form (`callee` + `arg`): Python and TypeScript call sites of a matching callee carry `CallFacts::call_args` and `CallReceiver::ArgOnly` (ticket 95); without such a rule the facts are unchanged.
/// v53: a TypeScript callable's lines start at its first decorator (ticket 98).
/// v54: one `file_pattern` matcher for every rule kind (ticket 102): `*.ts` is a file-name suffix, no longer a substring of the whole path, so a contract pattern no longer reads a `.py` file under `charts/`; a Celery task's explicit name is the `name=` keyword argument only.
/// v55: Django and DRF view methods and `@api_view` functions are `HttpEndpoint` entries named `Class.method`, signature `django-view VERB Name` (ticket T104a); files with no `rest_framework` / `django.views` import are unchanged.
/// v56: Python `Cls().m()` and `x = Cls(); x.m()` call sites carry `CallReceiver::Constructed` / `ConstructedLocal` (ticket 104b).
/// v57: a Python producer (`.delay` / `.apply_async` on a Celery task, a Kafka-shaped `produce` / `send`) sits on its own node at the line of the method token, named after its topic (`Queue` for Celery, `EventStream` otherwise), instead of on the enclosing function (ticket T104c); `CelerySite` gained `line`.
/// v58: Django signals (ticket T104d): a `@receiver(sig)` function consumes `sig`, `X.send(sender=..)` produces it and `X.connect(h)` is a consumer site at the `connect` token, all `Broker::InProc`; `CallFacts` gained `entry_refs` (the handler `h` an entry site is anchored on). Files with no `django` import are unchanged.
/// v59: a Celery canvas signature (`x.s(..)`, `x.si(..)`, `x.signature(..)`) is a producer of task `x` at its own method token, wherever it sits (chain, group, `|`, `link=`, a return); `x.s(..).delay()` stays one site (ticket T105a).
/// v60: a Celery task decorator `queue="Q"` and a send `apply_async(queue="Q")` / `.set(queue="Q")` / `.signature(.., queue="Q")` record a `&Q=<task>` route in `rpc_calls`, read at query time only; `x.s(..).set(..)` is looked through as a wrapper; `CelerySite` gained `queue` (ticket T105b-1).
/// v61: a literal Celery `task_routes` / `CELERY_TASK_ROUTES` / `CELERY_ROUTES` dict (module level or `<x>.conf.<name>`) records one `&<queue>~<pattern>` route per `"pattern": {"queue": ".."}` entry on the file's first node (the last assignment of the file only), matched against task names at query time; a Celery task with a dotted `name=` records `&~<name>` on its node (ticket T105b-2).
const SCHEMA_VERSION: u8 = 61;

/// How long a cache statement waits for another connection's lock (other processes of the
/// same workspace share the database) before failing with `SQLITE_BUSY`.
const BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// `[cache] max_size_mb` default: 2 GiB per workspace.
pub const DEFAULT_MAX_SIZE_MB: u64 = 2048;

/// A `put_batch` writing more entries than this re-checks the quota afterwards. Small
/// batches (a handful of edited files on an incremental reload) cannot move the size
/// meaningfully and skip the check.
pub const QUOTA_CHECK_MIN_WRITES: usize = 100;

/// Entries deleted per eviction transaction.
pub const EVICTION_BATCH: usize = 1000;

/// Eviction stops once live data fits in this share of the quota, so that a cache sitting
/// right at its quota does not evict on every write.
const EVICTION_TARGET_PERCENT: u64 = 80;

/// Upper bound on the WAL file left behind after a checkpoint. Without it a single large
/// transaction (a cold boot writing every entry at once) leaves a WAL as big as that
/// transaction on disk until the next `TRUNCATE` checkpoint.
const WAL_SIZE_LIMIT_BYTES: u64 = 64 * 1024 * 1024;

/// SHA-256 of `data`. Exposed so callers computing a `PersistentIndexCache::key_for` input
/// fingerprint (e.g. `mesh-server`'s per-scan extraction-config fingerprint) don't need `ring`
/// as a direct dependency of their own.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut ctx = Context::new(&SHA256);
    ctx.update(data);
    let digest = ctx.finish();
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

/// Counters since this cache was opened. `errors` counts every SQLite failure (including
/// `SQLITE_BUSY` past `busy_timeout`) that was swallowed to keep the cache optional.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub errors: u64,
    pub evicted: u64,
}

/// What one [`PersistentIndexCache::enforce_quota`] call did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QuotaOutcome {
    /// Database + WAL bytes before the check.
    pub size_before: u64,
    /// Database + WAL bytes after the check (equal to `size_before` when under quota).
    pub size_after: u64,
    /// Entries deleted.
    pub evicted: u64,
}

struct Inner {
    conn: Connection,
    /// Keys served by `get` since the last `put_batch`, whose `last_accessed_at` is bumped
    /// in that batch's transaction instead of one write per read.
    touched: Vec<[u8; 32]>,
}

/// Content-hash-keyed cache of one blob per (path, content hash, repo, config) tuple.
///
/// `inner` is a single `Mutex`, so every `get()` from every parallel scan thread
/// serializes on one lock — deliberately not a connection pool. A read this cheap (one indexed
/// lookup) is still far faster serialized than a tree-sitter parse run in parallel, which is
/// the comparison that matters for step 3.2's goal; sharding reads across a connection pool
/// would only be worth the added complexity if lock contention itself became the bottleneck,
/// which the measured boot-time wins (`docs/quality.md`) show it currently is not.
pub struct PersistentIndexCache {
    inner: Mutex<Inner>,
    /// `None` for an in-memory database.
    db_path: Option<PathBuf>,
    max_size_bytes: u64,
    hits: AtomicU64,
    misses: AtomicU64,
    errors: AtomicU64,
    evicted: AtomicU64,
}

/// Unix time in milliseconds: `updated_at` and `last_accessed_at` use it so that two scans a
/// few milliseconds apart (tests, back-to-back reloads) still order correctly for LRU.
fn unix_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn wal_path(db: &Path) -> PathBuf {
    let mut s = db.as_os_str().to_os_string();
    s.push("-wal");
    PathBuf::from(s)
}

impl PersistentIndexCache {
    /// `~/.cache/mesh-mcp/workspaces/<workspace_id>/index-cache.db`.
    pub fn workspace_db_path(workspace_id: &str) -> PathBuf {
        crate::paths::mesh_cache_dir()
            .join("workspaces")
            .join(workspace_id)
            .join("index-cache.db")
    }

    /// The pre-4.4 machine-wide database (`~/.cache/mesh-mcp/index-cache.db`). Never opened
    /// any more; exposed so `doctor` can report and remove it.
    pub fn legacy_global_db_path() -> PathBuf {
        crate::paths::mesh_cache_dir().join("index-cache.db")
    }

    /// Runs `PRAGMA quick_check` on the SQLite database at `path`, which must already
    /// exist (never creates one — a fresh, empty database would trivially pass, and
    /// this must never be the reason one gets created). Used for both this cache and
    /// `AuditLogger`'s database, so it lives here rather than as a
    /// method tied to one or the other. `Ok(true)` is "ok", `Ok(false)` a reported
    /// corruption, `Err` a failure to even open the file (itself a strong corruption
    /// signal).
    pub fn quick_check(path: &Path) -> Result<bool, IndexCacheError> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let result: String = conn.query_row("PRAGMA quick_check;", [], |r| r.get(0))?;
        Ok(result.eq_ignore_ascii_case("ok"))
    }

    /// `[cache] max_size_mb` in bytes. `0` is treated as 1 MB: a zero quota would evict every
    /// entry right after writing it.
    pub fn quota_bytes_from_mb(max_size_mb: u64) -> u64 {
        max_size_mb.max(1).saturating_mul(1024 * 1024)
    }

    /// Which directory under `workspaces/` holds the cache of the workspace at `base_dir`:
    /// inside a Git repository, [`crate::identity::cache_family_id`] of its repository, one
    /// database for every worktree and every config file (the binary version and
    /// [`SCHEMA_VERSION`] are in every key, so a record is only read back by the version
    /// that wrote it); outside Git, the workspace's own
    /// [`crate::socket::workspace_id`] as before 8.0.0.
    pub fn cache_dir_id(base_dir: &Path, config_file: Option<&Path>) -> CacheDirId {
        let identity = crate::identity::WorkspaceIdentity::resolve(base_dir, config_file);
        match identity.family {
            Some(family) => CacheDirId::Family {
                id: crate::identity::cache_family_id(&family),
                common_dir: family.common_dir,
            },
            None => CacheDirId::Workspace {
                id: identity.legacy_id,
            },
        }
    }

    /// Opens the database of the workspace rooted at `base_dir` (see
    /// [`Self::cache_dir_id`] and [`Self::workspace_db_path`]) with a quota of `max_size_mb`.
    /// Several processes, and several worktrees, open the same file: WAL mode,
    /// [`BUSY_TIMEOUT`], the `BEGIN IMMEDIATE` schema check and one write transaction per
    /// scan make that safe, and the quota bounds the shared file.
    pub fn open_for_workspace(
        base_dir: &Path,
        config_file: Option<&Path>,
        max_size_mb: u64,
    ) -> Result<Self, IndexCacheError> {
        let dir_id = Self::cache_dir_id(base_dir, config_file);
        let db_path = Self::workspace_db_path(dir_id.id());
        // `workspaces/` itself lists every indexed workspace's id: owner-only, like the
        // per-workspace directory `open` creates under it.
        if let Some(workspaces) = db_path.parent().and_then(Path::parent) {
            std::fs::create_dir_all(workspaces)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ =
                    std::fs::set_permissions(workspaces, std::fs::Permissions::from_mode(0o700));
            }
        }
        // After `open`, which creates the directory: written before it, a marker was lost
        // on the very first open of a directory.
        let cache = Self::open(db_path, Self::quota_bytes_from_mb(max_size_mb))?;
        match &dir_id {
            CacheDirId::Family { id, common_dir } => Self::write_family_marker(id, common_dir),
            CacheDirId::Workspace { id } => Self::write_workspace_path_marker(id, base_dir),
        }
        Ok(cache)
    }

    /// Marker file naming the canonical `base_dir` a workspace id's cache
    /// belongs to. `workspace_id` folds in this binary's
    /// version, so upgrading leaves the previous version's directory under
    /// `workspaces/` behind with nothing pointing back to it; `doctor --fix`
    /// reads this marker to recognize "an old-version leftover for the
    /// project I was just asked about" without touching any other project's
    /// cache on the same machine. Best-effort: a write failure only costs
    /// `doctor --fix` this one cleanup, never the cache itself.
    ///
    /// Written only in a per-workspace directory (outside Git, and by every 7.x version).
    /// A repository's shared directory gets [`Self::write_family_marker`] instead: a
    /// `workspace_path` there would name whichever worktree opened it last, flip-flop
    /// between worktrees, and let `doctor` run in one worktree take the live shared cache
    /// for a leftover of another.
    fn write_workspace_path_marker(workspace_id: &str, base_dir: &Path) {
        let Some(dir) = Self::workspace_db_path(workspace_id)
            .parent()
            .map(Path::to_path_buf)
        else {
            return;
        };
        let canonical = dunce::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
        let _ = std::fs::write(
            dir.join("workspace_path"),
            canonical.to_string_lossy().as_bytes(),
        );
    }

    /// Marker file of a repository's shared directory: the canonical common Git directory
    /// its id was hashed from, the same for every worktree (so it never changes once
    /// written). Rewritten only when missing or different. Best-effort, like
    /// [`Self::write_workspace_path_marker`].
    fn write_family_marker(cache_id: &str, common_dir: &Path) {
        let Some(dir) = Self::workspace_db_path(cache_id)
            .parent()
            .map(Path::to_path_buf)
        else {
            return;
        };
        let marker = dir.join(FAMILY_MARKER);
        let text = common_dir.to_string_lossy();
        if std::fs::read_to_string(&marker).is_ok_and(|t| t == text) {
            return;
        }
        // Every worktree's process may write it at the same time: a temp file per process
        // renamed into place, so a reader never sees a half-written marker.
        let tmp = dir.join(format!(".{FAMILY_MARKER}.{}.tmp", std::process::id()));
        if std::fs::write(&tmp, text.as_bytes()).is_err() {
            let _ = std::fs::remove_file(&tmp);
            return;
        }
        if std::fs::rename(&tmp, &marker).is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    }

    /// Reads back a shared directory's [`Self::write_family_marker`], if present.
    pub fn read_family_marker(cache_id: &str) -> Option<PathBuf> {
        let dir = Self::workspace_db_path(cache_id).parent()?.to_path_buf();
        let text = std::fs::read_to_string(dir.join(FAMILY_MARKER)).ok()?;
        Some(PathBuf::from(text))
    }

    /// Reads back a workspace cache directory's [`Self::write_workspace_path_marker`],
    /// if present — the canonical base directory it was opened for.
    pub fn read_workspace_path_marker(workspace_id: &str) -> Option<PathBuf> {
        let dir = Self::workspace_db_path(workspace_id)
            .parent()?
            .to_path_buf();
        let text = std::fs::read_to_string(dir.join("workspace_path")).ok()?;
        Some(PathBuf::from(text))
    }

    /// Opens (creating if absent) the cache database at `db_path` with a quota of
    /// `max_size_bytes`, then enforces the quota once. Deliberately duplicates (rather than
    /// shares) `AuditLogger::new`'s WAL/permissions setup (Commandment 7): the two are
    /// independent databases with independent lifecycles — this one is a disposable
    /// performance cache safe to delete any time, the audit log is a cryptographically chained
    /// record that must never be.
    pub fn open(db_path: PathBuf, max_size_bytes: u64) -> Result<Self, IndexCacheError> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
        let conn = Connection::open(&db_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o600));
        }
        Self::from_connection(conn, Some(db_path), max_size_bytes)
    }

    /// In-memory database with the default quota (tests, and callers that want the cache's
    /// semantics without persistence).
    pub fn in_memory() -> Result<Self, IndexCacheError> {
        Self::from_connection(
            Connection::open_in_memory()?,
            None,
            Self::quota_bytes_from_mb(DEFAULT_MAX_SIZE_MB),
        )
    }

    fn from_connection(
        mut conn: Connection,
        db_path: Option<PathBuf>,
        max_size_bytes: u64,
    ) -> Result<Self, IndexCacheError> {
        conn.busy_timeout(BUSY_TIMEOUT)?;
        // Must precede the first table creation to take effect without a VACUUM; a no-op on
        // a database that already has tables (handled by the version check below).
        conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")?;

        if db_path.is_some() {
            let current_mode: String = conn
                .query_row("PRAGMA journal_mode;", [], |row| row.get(0))
                .unwrap_or_default();
            if !current_mode.eq_ignore_ascii_case("wal") {
                let _ = conn.query_row("PRAGMA journal_mode = WAL;", [], |_| Ok(()));
            }
        }
        conn.execute_batch(&format!(
            "PRAGMA synchronous = NORMAL; PRAGMA journal_size_limit = {WAL_SIZE_LIMIT_BYTES};"
        ))?;

        Self::ensure_schema(&mut conn)?;

        let cache = Self {
            inner: Mutex::new(Inner {
                conn,
                touched: Vec::new(),
            }),
            db_path,
            max_size_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
        };
        cache.enforce_quota()?;
        Ok(cache)
    }

    /// Creates the current layout unless the database already has it. Every process of one
    /// workspace (a CLI `run --standalone` next to a `meshd`, several editors) opens the same
    /// file, so the check-and-create runs in one `BEGIN IMMEDIATE` transaction that re-reads
    /// `user_version` under the write lock: a plain read-then-create let two processes opening
    /// a new database both see version 0, and the second then failed its open on "table
    /// already exists" (or dropped the tables the first had just started filling).
    fn ensure_schema(conn: &mut Connection) -> Result<(), IndexCacheError> {
        // Pass 1 recreates the layout in place when the database already uses incremental
        // auto-vacuum (always, for a new file: the pragma above precedes its first table).
        // Otherwise it only drops the old tables; the `VACUUM` switching the mode cannot run
        // inside a transaction, and pass 2 then creates the tables.
        for pass in 0..2 {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let user_version: i64 = tx.query_row("PRAGMA user_version;", [], |r| r.get(0))?;
            if user_version == i64::from(SCHEMA_VERSION) {
                tx.commit()?;
                return Ok(());
            }
            // A database from another layout (or a brand-new file): the cache is disposable,
            // so start over rather than migrate.
            tx.execute_batch(
                "DROP TABLE IF EXISTS file_index_access;
                 DROP TABLE IF EXISTS file_index_cache;",
            )?;
            let auto_vacuum: i64 = tx.query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))?;
            if auto_vacuum == 2 || pass == 1 {
                tx.execute_batch(&format!(
                    "CREATE TABLE file_index_cache (
                         cache_key BLOB PRIMARY KEY,
                         payload BLOB NOT NULL,
                         updated_at INTEGER NOT NULL
                     );
                     CREATE TABLE file_index_access (
                         cache_key BLOB PRIMARY KEY,
                         last_accessed_at INTEGER NOT NULL,
                         payload_rowid INTEGER NOT NULL
                     ) WITHOUT ROWID;
                     CREATE INDEX file_index_access_lru
                         ON file_index_access (last_accessed_at, payload_rowid);
                     PRAGMA user_version = {SCHEMA_VERSION};"
                ))?;
                tx.commit()?;
                return Ok(());
            }
            tx.commit()?;
            // Best effort: another process reading the file can make `VACUUM` fail; the
            // cache then works without returning freed pages to the filesystem.
            if let Err(e) = conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;") {
                tracing::warn!(
                    target: "mesh::index_cache",
                    "Could not switch the index cache to incremental auto-vacuum: {e}"
                );
            }
        }
        Ok(())
    }

    /// Cache key for one file's extraction: every input the caller's extraction depends on
    /// (path, content hash, repo id, a config fingerprint) folded together with
    /// `SCHEMA_VERSION`. Two files with identical bytes at different paths, or the same file
    /// re-scanned under a changed config, get different keys — this cache never conflates
    /// them.
    ///
    /// `rel_path` is the file's path relative to its workspace root with components joined
    /// by `/` (`mesh_parsers::root_relative`), never an absolute path: one database serves
    /// every checkout of a repository (8.0.0), and two checkouts of one commit must produce
    /// the same keys. Anything else the extraction reads from the absolute path belongs in
    /// `config_fingerprint`.
    ///
    /// The binary version is part of the key too: the database is shared by every
    /// worktree of a repository whatever mesh-mcp version opens it, so without it an
    /// extraction fix in a patch release would keep serving the previous release's records
    /// for every unchanged file until someone remembered to bump [`SCHEMA_VERSION`]. Rows
    /// of a version no longer running age out through LRU eviction.
    pub fn key_for(
        rel_path: &str,
        content_hash: &[u8; 32],
        repo_id: RepoId,
        config_fingerprint: &[u8; 32],
    ) -> [u8; 32] {
        Self::key_for_version(
            env!("CARGO_PKG_VERSION"),
            rel_path,
            content_hash,
            repo_id,
            config_fingerprint,
        )
    }

    /// [`Self::key_for`] with the binary version given explicitly (tests).
    pub fn key_for_version(
        version: &str,
        rel_path: &str,
        content_hash: &[u8; 32],
        repo_id: RepoId,
        config_fingerprint: &[u8; 32],
    ) -> [u8; 32] {
        let mut ctx = Context::new(&SHA256);
        ctx.update(&[SCHEMA_VERSION]);
        ctx.update(&(version.len() as u64).to_le_bytes());
        ctx.update(version.as_bytes());
        ctx.update(&(rel_path.len() as u64).to_le_bytes());
        ctx.update(rel_path.as_bytes());
        ctx.update(content_hash);
        ctx.update(&repo_id.to_le_bytes());
        ctx.update(config_fingerprint);
        let digest = ctx.finish();
        let mut out = [0u8; 32];
        out.copy_from_slice(digest.as_ref());
        out
    }

    pub fn max_size_bytes(&self) -> u64 {
        self.max_size_bytes
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            evicted: self.evicted.load(Ordering::Relaxed),
        }
    }

    fn record_error(&self, what: &str, e: &rusqlite::Error) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(target: "mesh::index_cache", "{what}: {e}");
    }

    pub fn get(&self, key: &[u8; 32]) -> Option<Vec<u8>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match inner
            .conn
            .query_row(
                "SELECT payload FROM file_index_cache WHERE cache_key = ?1",
                params![key.as_slice()],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()
        {
            Ok(Some(payload)) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                inner.touched.push(*key);
                Some(payload)
            }
            Ok(None) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            // A genuine SQLite error (locked past `busy_timeout`, corrupted db, ...) is not
            // the same as a normal cache miss: `.optional()` already turned "no rows" into
            // `Ok(None)`, so anything reaching here is worth surfacing — silently returning
            // `None` on every lookup forever, indistinguishable from a merely cold cache,
            // would otherwise hide a real regression.
            Err(e) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                self.record_error("Cache lookup failed", &e);
                None
            }
        }
    }

    /// One transaction for every cache miss this scan produced, plus the batched
    /// `last_accessed_at` bump of every key `get` served since the previous call. Called once
    /// after a full parallel scan pass completes (also with no entries, to flush the access
    /// times), never per file: many small transactions against one WAL connection would
    /// serialize scan threads against fsync latency. Enforces the quota when more than
    /// [`QUOTA_CHECK_MIN_WRITES`] entries were written, or when the database + WAL already
    /// exceed it.
    pub fn put_batch(&self, entries: &[CacheEntry]) {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if entries.is_empty() && inner.touched.is_empty() {
                return;
            }
            let touched = std::mem::take(&mut inner.touched);
            let now = unix_now_ms();
            let tx = match inner
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(tx) => tx,
                Err(e) => {
                    self.record_error("Failed to open cache write transaction", &e);
                    return;
                }
            };
            let mut failed = false;
            {
                let upsert_access = |tx: &rusqlite::Transaction, key: &[u8; 32]| {
                    tx.execute(
                        "INSERT INTO file_index_access (cache_key, last_accessed_at, payload_rowid) \
                         VALUES (?1, ?2, ?3) \
                         ON CONFLICT(cache_key) DO UPDATE SET \
                             last_accessed_at = excluded.last_accessed_at, \
                             payload_rowid = excluded.payload_rowid",
                        params![key.as_slice(), now, tx.last_insert_rowid()],
                    )
                };
                for (key, payload) in entries {
                    let res = tx
                        .execute(
                            "INSERT OR REPLACE INTO file_index_cache (cache_key, payload, updated_at) \
                             VALUES (?1, ?2, ?3)",
                            params![key.as_slice(), payload, now],
                        )
                        .and_then(|_| upsert_access(&tx, key));
                    if let Err(e) = res {
                        self.record_error("Failed to write cache entry", &e);
                        failed = true;
                        break;
                    }
                }
                if !failed {
                    for key in &touched {
                        // `UPDATE`, not upsert: a key evicted between its `get` and this flush
                        // must not come back as an access row without a payload.
                        if let Err(e) = tx.execute(
                            "UPDATE file_index_access SET last_accessed_at = ?2 WHERE cache_key = ?1",
                            params![key.as_slice(), now],
                        ) {
                            self.record_error("Failed to record cache access", &e);
                            failed = true;
                            break;
                        }
                    }
                }
            }
            if failed {
                return;
            }
            if let Err(e) = tx.commit() {
                self.record_error("Failed to commit cache batch", &e);
                return;
            }
        }
        // The plan's trigger (> 100 entries written) plus a stat-only size check: small
        // batches and access-time flushes also grow the WAL, and two `metadata` calls are
        // cheap enough to never let those drift past the quota until the next open.
        if entries.len() > QUOTA_CHECK_MIN_WRITES || self.size_bytes() > self.max_size_bytes {
            if let Err(e) = self.enforce_quota() {
                if let IndexCacheError::Sqlite(ref e) = e {
                    self.record_error("Cache quota enforcement failed", e);
                } else {
                    tracing::warn!(target: "mesh::index_cache", "Cache quota enforcement failed: {e}");
                }
            }
        }
    }

    /// Current footprint in bytes: database file plus its WAL (a file-backed cache), or
    /// allocated pages (in memory).
    pub fn size_bytes(&self) -> u64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.size_locked(&inner.conn)
    }

    fn size_locked(&self, conn: &Connection) -> u64 {
        match &self.db_path {
            Some(p) => file_len(p) + file_len(&wal_path(p)),
            None => Self::pages(conn, "page_count").saturating_mul(Self::pages(conn, "page_size")),
        }
    }

    fn pages(conn: &Connection, pragma: &str) -> u64 {
        conn.query_row(&format!("PRAGMA {pragma};"), [], |r| r.get::<_, i64>(0))
            .map(|v| v.max(0) as u64)
            .unwrap_or(0)
    }

    /// Bytes of pages holding data (allocated pages minus the freelist).
    fn live_bytes(conn: &Connection) -> u64 {
        let used =
            Self::pages(conn, "page_count").saturating_sub(Self::pages(conn, "freelist_count"));
        used.saturating_mul(Self::pages(conn, "page_size"))
    }

    fn checkpoint(conn: &Connection) {
        // Best effort: a reader in another process can hold the WAL; the size check then
        // simply counts the WAL too. Run without the busy handler: a `TRUNCATE` checkpoint
        // waits through it for every reader of an older snapshot *while blocking new
        // writers*, so with `BUSY_TIMEOUT` it held another process's cache writes off for up
        // to that same timeout, and they failed with `SQLITE_BUSY`. Without it, the
        // checkpoint copies what it can and returns at once.
        if conn.busy_timeout(std::time::Duration::ZERO).is_err() {
            return;
        }
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));
        let _ = conn.busy_timeout(BUSY_TIMEOUT);
    }

    /// Brings the database under its quota: if database + WAL exceed it, deletes the least
    /// recently used entries in batches of [`EVICTION_BATCH`] until live data fits in 80 % of
    /// the quota, then releases the freed pages (`PRAGMA incremental_vacuum`) and truncates
    /// the WAL. Called by `open` and by `put_batch`; public for callers and tests.
    /// Entries to delete for `live` bytes of pages to fit in `target`: the excess divided by
    /// the average entry footprint, rounded up, between 1 and [`EVICTION_BATCH`]. Pages only
    /// return to the freelist once empty, so one step can fall short; the caller loops with
    /// the remaining (smaller) excess rather than overshooting.
    fn eviction_batch(live: u64, target: u64, entries: u64) -> i64 {
        let excess = live.saturating_sub(target);
        let per_entry = (live / entries.max(1)).max(1);
        let wanted = excess.div_ceil(per_entry).clamp(1, EVICTION_BATCH as u64);
        i64::try_from(wanted).unwrap_or(1)
    }

    pub fn enforce_quota(&self) -> Result<QuotaOutcome, IndexCacheError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let conn = &inner.conn;
        if self.db_path.is_some() {
            Self::checkpoint(conn);
        }
        let size_before = self.size_locked(conn);
        if size_before <= self.max_size_bytes {
            return Ok(QuotaOutcome {
                size_before,
                size_after: size_before,
                evicted: 0,
            });
        }
        let target = self.max_size_bytes / 100 * EVICTION_TARGET_PERCENT;
        let mut evicted = 0u64;
        loop {
            // Read and delete in one write transaction: another process sharing this
            // workspace's database may be writing or evicting at the same time.
            let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let live = Self::live_bytes(&tx);
            if live <= target {
                break;
            }
            // Delete only about as many entries as the excess needs, never a full
            // `EVICTION_BATCH` by default: with fixed batches, missing the target by a few
            // bytes after one batch deleted a whole second one, which on a cache of
            // 1.5 batches meant all of it (and whether a run kept 500 entries or none
            // hinged on the payload sizes, i.e. on the length of the workspace path).
            let entries: i64 =
                tx.query_row("SELECT count(*) FROM file_index_access", [], |r| r.get(0))?;
            let batch = Self::eviction_batch(live, target, u64::try_from(entries).unwrap_or(0));
            // Ties on `last_accessed_at` (every entry one scan wrote or hit shares its
            // timestamp) break on the payload's rowid, i.e. its storage order, so a batch
            // frees whole pages. Breaking them on the random `cache_key` spread every
            // batch's deletions over all pages: no page ever emptied, `live_bytes` barely
            // moved, and the loop evicted the entire cache instead of its oldest 20 %.
            let keys: Vec<Vec<u8>> = {
                let mut stmt = tx.prepare_cached(
                    "SELECT cache_key FROM file_index_access \
                     ORDER BY last_accessed_at, payload_rowid LIMIT ?1",
                )?;
                let rows = stmt.query_map(params![batch], |r| r.get(0))?;
                rows.collect::<Result<_, _>>()?
            };
            if keys.is_empty() {
                // Only payload rows without an access row can remain (never written by
                // this version): drop them oldest-first the same way.
                let removed = tx.execute(
                    "DELETE FROM file_index_cache WHERE rowid IN (
                         SELECT rowid FROM file_index_cache ORDER BY updated_at, rowid LIMIT ?1)",
                    params![EVICTION_BATCH as i64],
                )?;
                tx.commit()?;
                if removed == 0 {
                    break;
                }
                evicted += removed as u64;
                continue;
            }
            for key in &keys {
                tx.execute(
                    "DELETE FROM file_index_cache WHERE cache_key = ?1",
                    params![key],
                )?;
                tx.execute(
                    "DELETE FROM file_index_access WHERE cache_key = ?1",
                    params![key],
                )?;
            }
            tx.commit()?;
            evicted += keys.len() as u64;
        }
        {
            // Each `sqlite3_step` of `incremental_vacuum` frees one page, so it must be stepped
            // to completion (`execute_batch` would free a single page).
            let mut stmt = conn.prepare("PRAGMA incremental_vacuum;")?;
            let mut rows = stmt.query([])?;
            while rows.next()?.is_some() {}
        }
        if self.db_path.is_some() {
            Self::checkpoint(conn);
        }
        let size_after = self.size_locked(conn);
        self.evicted.fetch_add(evicted, Ordering::Relaxed);
        tracing::info!(
            target: "mesh::index_cache",
            "Index cache over quota ({} > {} bytes): evicted {} least recently used entries, now {} bytes.",
            size_before,
            self.max_size_bytes,
            evicted,
            size_after
        );
        Ok(QuotaOutcome {
            size_before,
            size_after,
            evicted,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> [u8; 32] {
        sha256(&i.to_le_bytes())
    }

    fn rows(cache: &PersistentIndexCache, table: &str) -> i64 {
        let inner = cache.inner.lock().expect("lock");
        inner
            .conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .expect("count")
    }

    #[test]
    fn miss_then_hit_after_put() {
        let cache = PersistentIndexCache::in_memory().expect("open");
        let hash = [7u8; 32];
        let fp = [9u8; 32];
        let key = PersistentIndexCache::key_for("a/b.rs", &hash, 0, &fp);
        assert!(cache.get(&key).is_none());
        cache.put_batch(&[(key, b"payload".to_vec())]);
        assert_eq!(cache.get(&key), Some(b"payload".to_vec()));
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses, stats.errors), (1, 1, 0));
    }

    #[test]
    fn sha256_is_deterministic_and_input_sensitive() {
        assert_eq!(sha256(b"x"), sha256(b"x"));
        assert_ne!(sha256(b"x"), sha256(b"y"));
    }

    #[test]
    fn different_path_same_content_hash_misses() {
        let hash = [1u8; 32];
        let fp = [2u8; 32];
        let key_a = PersistentIndexCache::key_for("a.rs", &hash, 0, &fp);
        let key_b = PersistentIndexCache::key_for("b.rs", &hash, 0, &fp);
        assert_ne!(key_a, key_b);
    }

    #[test]
    fn different_config_fingerprint_misses() {
        let hash = [1u8; 32];
        let key_a = PersistentIndexCache::key_for("a.rs", &hash, 0, &[2u8; 32]);
        let key_b = PersistentIndexCache::key_for("a.rs", &hash, 0, &[3u8; 32]);
        assert_ne!(key_a, key_b);
    }

    #[test]
    fn different_repo_id_misses() {
        let hash = [1u8; 32];
        let fp = [2u8; 32];
        let key_a = PersistentIndexCache::key_for("a.rs", &hash, 0, &fp);
        let key_b = PersistentIndexCache::key_for("a.rs", &hash, 1, &fp);
        assert_ne!(key_a, key_b);
    }

    /// The shared database outlives a binary upgrade: the same file with the same bytes
    /// under two versions must be two entries, so a patch release's extraction fix is
    /// never hidden behind the previous release's records.
    #[test]
    fn different_binary_version_misses() {
        let hash = [1u8; 32];
        let fp = [2u8; 32];
        let v800 = PersistentIndexCache::key_for_version("8.0.0", "a.rs", &hash, 0, &fp);
        let v801 = PersistentIndexCache::key_for_version("8.0.1", "a.rs", &hash, 0, &fp);
        assert_ne!(v800, v801);
        assert_eq!(
            PersistentIndexCache::key_for("a.rs", &hash, 0, &fp),
            PersistentIndexCache::key_for_version(env!("CARGO_PKG_VERSION"), "a.rs", &hash, 0, &fp)
        );
        // Length-prefixed: moving bytes between the version and the path changes the key.
        assert_ne!(
            PersistentIndexCache::key_for_version("8.0.0a", "b.rs", &hash, 0, &fp),
            PersistentIndexCache::key_for_version("8.0.0", "ab.rs", &hash, 0, &fp)
        );
    }

    #[test]
    fn workspace_db_path_is_scoped_by_workspace_id() {
        let a = PersistentIndexCache::workspace_db_path("aaaa");
        let b = PersistentIndexCache::workspace_db_path("bbbb");
        assert_ne!(a, b);
        assert!(a.ends_with("workspaces/aaaa/index-cache.db"));
        assert_ne!(a, PersistentIndexCache::legacy_global_db_path());
    }

    #[test]
    fn new_database_uses_incremental_auto_vacuum_and_current_schema() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = PersistentIndexCache::open(dir.path().join("c.db"), 1 << 30).expect("open");
        let inner = cache.inner.lock().expect("lock");
        let av: i64 = inner
            .conn
            .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))
            .expect("pragma");
        let uv: i64 = inner
            .conn
            .query_row("PRAGMA user_version;", [], |r| r.get(0))
            .expect("pragma");
        assert_eq!(av, 2, "auto_vacuum must be INCREMENTAL");
        assert_eq!(uv, i64::from(SCHEMA_VERSION));
    }

    #[test]
    fn database_from_an_older_layout_is_recreated() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("c.db");
        {
            let conn = Connection::open(&path).expect("open");
            conn.execute_batch(
                "CREATE TABLE file_index_cache (cache_key BLOB PRIMARY KEY, payload BLOB NOT NULL, updated_at INTEGER NOT NULL);
                 INSERT INTO file_index_cache VALUES (x'00', x'01', 0);",
            )
            .expect("v2 layout");
        }
        let cache = PersistentIndexCache::open(path, 1 << 30).expect("reopen");
        assert_eq!(rows(&cache, "file_index_cache"), 0);
        let inner = cache.inner.lock().expect("lock");
        let av: i64 = inner
            .conn
            .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))
            .expect("pragma");
        assert_eq!(av, 2);
    }

    #[test]
    fn access_times_are_flushed_in_batch_not_per_read() {
        let cache = PersistentIndexCache::in_memory().expect("open");
        cache.put_batch(&[(key(1), vec![1]), (key(2), vec![2])]);
        assert!(cache.get(&key(1)).is_some());
        assert!(cache.get(&key(1)).is_some());
        {
            let inner = cache.inner.lock().expect("lock");
            assert_eq!(inner.touched.len(), 2, "reads are only recorded in memory");
        }
        cache.put_batch(&[]);
        let inner = cache.inner.lock().expect("lock");
        assert!(
            inner.touched.is_empty(),
            "an empty batch still flushes access times"
        );
    }

    /// Inserting past a 10 MB test quota brings the database
    /// (file + WAL) back to at most 80 % of the quota, evicting least recently used entries
    /// first.
    #[cfg(unix)]
    #[test]
    fn database_directory_and_wal_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir
            .path()
            .join("workspaces")
            .join("abc")
            .join("index-cache.db");
        let cache = PersistentIndexCache::open(path.clone(), 1 << 30).expect("open");
        cache.put_batch(&[(key(1), vec![1u8; 64])]);
        let mode = |p: &Path| std::fs::metadata(p).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode(path.parent().expect("dir")), 0o700);
        assert_eq!(mode(&path), 0o600);
        for suffix in ["-wal", "-shm"] {
            let mut side = path.as_os_str().to_os_string();
            side.push(suffix);
            let side = PathBuf::from(side);
            if side.exists() {
                assert_eq!(mode(&side), 0o600, "{}", side.display());
            }
        }
    }

    #[test]
    fn inserts_past_a_10mb_quota_shrink_back_under_80_percent() {
        const QUOTA: u64 = 10 * 1024 * 1024;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("index-cache.db");
        let cache = PersistentIndexCache::open(path.clone(), QUOTA).expect("open");

        // ~1 KB of incompressible-looking payload per entry, as measured for real
        // `FileIndex` rows (docs/quality.md, step 4.4).
        let payload = |i: u32| -> Vec<u8> {
            (0..32u32)
                .flat_map(|j| sha256(&(i * 64 + j).to_le_bytes()))
                .collect()
        };
        let mut next = 0u32;
        // The very first batch is marked hot: it is read before every later batch, so LRU
        // eviction must keep it.
        let hot: Vec<u32> = (0..50).collect();
        cache.put_batch(
            &hot.iter()
                .map(|&i| (key(i), payload(i)))
                .collect::<Vec<_>>(),
        );
        next += 50;
        let mut max_seen = 0u64;
        for _ in 0..50 {
            for &i in &hot {
                assert!(cache.get(&key(i)).is_some(), "hot entry {i} was evicted");
            }
            let batch: Vec<CacheEntry> = (next..next + 500).map(|i| (key(i), payload(i))).collect();
            next += 500;
            // The hot keys' access bump is flushed in the same transaction (same
            // millisecond timestamp) as the newest writes, so they are never the oldest.
            cache.put_batch(&batch);
            max_seen = max_seen.max(cache.size_bytes());
            assert!(
                cache.size_bytes() <= QUOTA,
                "size {} exceeds quota {QUOTA} after a checked batch",
                cache.size_bytes()
            );
        }
        let written = u64::from(next) * 1024;
        assert!(written > 2 * QUOTA, "test must write well past the quota");
        let stats = cache.stats();
        assert!(stats.evicted > 0, "eviction must have happened");
        assert_eq!(stats.errors, 0);
        // Force a fresh over-quota check to observe the 80 % target directly.
        let batch: Vec<CacheEntry> = (next..next + 3000).map(|i| (key(i), payload(i))).collect();
        cache.put_batch(&batch);
        let size = cache.size_bytes();
        assert!(
            size <= QUOTA / 100 * 80,
            "size {size} after eviction must be <= 80% of {QUOTA} (max seen {max_seen})"
        );
        assert_eq!(size, file_len(&path) + file_len(&wal_path(&path)));
        // LRU trimming, not a wipe: what survives still fills most of the 80 % target
        // (1 KB payloads, so at least half of it is ~4 000 entries).
        let kept = rows(&cache, "file_index_cache");
        assert!(
            u64::try_from(kept).expect("count") * 1024 >= QUOTA / 100 * 80 / 2,
            "eviction must stop near its target, not empty the cache: {kept} entries kept"
        );
        for &i in &hot {
            assert!(cache.get(&key(i)).is_some(), "hot entry {i} was evicted");
        }
        assert_eq!(
            rows(&cache, "file_index_cache"),
            rows(&cache, "file_index_access"),
            "every payload row keeps exactly one access row"
        );
    }

    /// Regression (CI flake): 1 500 entries against a 1 MiB quota, the shape
    /// of `mesh-server`'s `partially_evicted_cache_indexes_exactly_like_no_cache`. With fixed
    /// 1 000-entry batches, whether one batch reached the 80 % target depended on the payload
    /// size (the absolute paths inside it): a few bytes short and the second batch deleted
    /// everything. Every payload size must now land under the target with entries kept.
    #[test]
    fn eviction_stops_near_target_whatever_the_entry_size() {
        const QUOTA: u64 = 1024 * 1024;
        let target = QUOTA / 100 * EVICTION_TARGET_PERCENT;
        for payload_len in (900..=1400).step_by(25) {
            let dir = tempfile::tempdir().expect("tempdir");
            let cache =
                PersistentIndexCache::open(dir.path().join("index-cache.db"), QUOTA).expect("open");
            for round in 0..3u32 {
                let batch: Vec<CacheEntry> = (0..1500u32)
                    .map(|i| (key(round * 10_000 + i), vec![(i % 251) as u8; payload_len]))
                    .collect();
                cache.put_batch(&batch);
                let size = cache.size_bytes();
                let kept = u64::try_from(rows(&cache, "file_index_cache")).expect("count");
                assert!(
                    size <= target,
                    "payload {payload_len} round {round}: {size} bytes > target {target}"
                );
                // Trimmed to about the target, not emptied (an empty database is ~24 KB).
                assert!(
                    kept > 0 && size >= target * 3 / 4,
                    "payload {payload_len} round {round}: only {kept} entries kept ({size} bytes)"
                );
            }
            assert_eq!(cache.stats().errors, 0);
        }
    }

    /// Regression (Windows CI flake): a `TRUNCATE` checkpoint waits, through
    /// the busy handler, for every reader of an older snapshot and blocks new writers while
    /// it waits. Run with the 5 s `busy_timeout`, one process's quota check held the write
    /// lock for up to 5 s and another process's cache write (same 5 s budget) gave up with
    /// `SQLITE_BUSY`. The checkpoint is best effort and must not wait on anyone.
    #[test]
    fn checkpoint_never_blocks_writers_behind_a_stale_reader() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("index-cache.db");
        let writer = PersistentIndexCache::open(path.clone(), 1 << 30).expect("open writer");
        writer.put_batch(&[(key(0), vec![0u8; 512])]);
        // Another process in the middle of a read: its snapshot goes stale on the next write.
        let reader = Connection::open(&path).expect("reader");
        reader.execute_batch("BEGIN;").expect("begin");
        let _: i64 = reader
            .query_row("SELECT count(*) FROM file_index_cache", [], |r| r.get(0))
            .expect("read");
        writer.put_batch(&[(key(1), vec![1u8; 512])]);

        let started = std::time::Instant::now();
        let checker = PersistentIndexCache::open(path.clone(), 1 << 30).expect("open checker");
        let _ = checker.enforce_quota().expect("quota check");
        let waited = started.elapsed();
        writer.put_batch(&[(key(2), vec![2u8; 512])]);
        reader.execute_batch("COMMIT;").expect("commit");
        assert!(
            waited < std::time::Duration::from_secs(1),
            "open + quota check waited {waited:?} on a reader (holding writers off meanwhile)"
        );
        assert_eq!(writer.stats().errors, 0);
        assert_eq!(checker.stats().errors, 0);
    }

    #[test]
    fn reopening_over_quota_evicts_on_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("index-cache.db");
        {
            let cache = PersistentIndexCache::open(path.clone(), 1 << 30).expect("open");
            let batch: Vec<CacheEntry> = (0..4000u32).map(|i| (key(i), vec![7u8; 1024])).collect();
            cache.put_batch(&batch);
        }
        let quota = 2 * 1024 * 1024;
        let cache = PersistentIndexCache::open(path, quota).expect("reopen");
        assert!(cache.stats().evicted > 0);
        assert!(cache.size_bytes() <= quota / 100 * 80);
    }
}
