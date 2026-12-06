use crate::types::CompactStr;
use crate::types::{
    ContractEdge, ContractNode, EdgeConfidence, EdgeKind, FilePath, NodeId, NodeKind, RepoId,
};
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

mod anomalies;
mod asyncapi;
mod broker;
mod calls;
mod channels;
mod delta;
mod dispatch;
mod event_diff;
mod flow;
mod flow_view;
mod index;
mod marks;
mod payload;
mod query;
mod reconcile;
mod render;
mod resolve;

pub use anomalies::{
    hub_topic, AnomalySite, CycleEdge, CycleEntry, EventAnomalies, FanOutProducer, HubRef, Missing,
    TopicEntry, UnresolvedEntry, UnresolvedReason, ANOMALY_FAN_OUT_CONSUMERS,
    ANOMALY_FAN_OUT_TOPICS, ANOMALY_MAX_CYCLE_SITES,
};
pub use asyncapi::{ObservedChannel, ObservedEvents, ASYNCAPI_PACKAGE};
pub use broker::{qualified_topic_key, split_qualified_topic_key, Broker};
pub use calls::{
    CallArg, CallFact, CallFacts, CallReceiver, CallStats, CallableFact, EntryRef, ImportFact,
    InjectionFact, TypeFact, TypeFactKind, CALLABLE_ID_BASE, MAX_DECLARED_EDGES_PER_RULE,
    MAX_DERIVED_CALL_SITES, MAX_MARKED_PER_RULE, MAX_STRUCTURAL_IMPLS, MAX_STRUCTURAL_PAIRS,
    MAX_TYPE_HOPS,
};
pub use channels::{Channel, ChannelSite};
pub use delta::ReconcileMode;
pub use dispatch::{
    arg_method_names, check_dispatch_rule, dispatch_arg_callees, dispatch_receivers, ArgGate,
    MAX_ARG_TEXT_BYTES,
};
pub use event_diff::{EventChannel, EventHop, EventHops, EventSite, HopEnd};
pub use flow::{
    FlowBounds, FlowDirection, FlowEnd, FlowEntry, FlowHop, FlowLimit, FlowNext, FlowOutcome,
    FlowSite, FlowStep, FlowStepKind, FlowTrace, DEFAULT_CALL_DEPTH, DEFAULT_EVENT_DEPTH,
    DEFAULT_FAN_OUT, MAX_CALL_DEPTH, MAX_EVENT_DEPTH, MAX_FAN_OUT, MAX_FLOW_HOPS,
};
pub use flow_view::FlowCentres;
pub use marks::{check_mark_rule, CallMark};
pub use payload::{
    json_family as payload_json_family, DeclaredPayloadTypes, FieldClash, FieldGap, NotCompared,
    PayloadEntry, PayloadFacts, PayloadField, PayloadImport, PayloadReport, PayloadShape,
    PayloadSide, PayloadSite, PayloadSkipReason, PayloadSkipped, PayloadType, SitePayload,
    MAX_PAYLOAD_FIELDS_PER_TYPE, MAX_PAYLOAD_SHAPES_PER_TOPIC, MAX_PAYLOAD_SITES_PER_FILE,
    MAX_PAYLOAD_TYPES_PER_FILE, MAX_PAYLOAD_TYPE_NAMES_PER_FILE,
};

#[cfg(test)]
mod anomalies_tests;
#[cfg(test)]
mod calls_dispatch_arg_tests;
#[cfg(test)]
mod calls_dispatch_tests;
#[cfg(test)]
mod calls_langs_tests;
#[cfg(test)]
mod calls_marks_tests;
#[cfg(test)]
mod calls_tests;
#[cfg(test)]
mod delta_tests;
#[cfg(test)]
mod flow_tests;
#[cfg(test)]
mod handler_ref_tests;
#[cfg(test)]
mod tests;

/// The wildcard tokens of a subject key: NATS (`.`-separated) has `*` for one token and a final
/// `>` for one or more; MQTT (`/`-separated) has `+` for one level and a final `#` for zero or
/// more. The separator picks the dialect, so `cache.+` or `src/*/x` stay literal keys.
fn subject_dialect(key: &str) -> (char, &'static str, &'static str) {
    if key.contains('/') {
        ('/', "+", "#")
    } else {
        ('.', "*", ">")
    }
}

/// Whether `key` is a wildcard subject.
pub fn is_subject_pattern(key: &str) -> bool {
    let (sep, one, rest) = subject_dialect(key);
    let mut tokens = key.split(sep).peekable();
    while let Some(t) = tokens.next() {
        if t == one || (t == rest && tokens.peek().is_none()) {
            return true;
        }
    }
    false
}

/// Whether the concrete subject `topic` is matched by the wildcard subject `pattern`. Both are
/// already lowercase. A topic with an empty token matches nothing.
pub fn subject_matches(pattern: &str, topic: &str) -> bool {
    let (sep, one, rest) = subject_dialect(pattern);
    if topic.split(sep).any(str::is_empty) {
        return false;
    }
    let mut p = pattern.split(sep).peekable();
    let mut t = topic.split(sep).peekable();
    while let Some(tok) = p.next() {
        let last = p.peek().is_none();
        if tok == rest && last {
            // MQTT `#` also matches its parent level; NATS `>` needs at least one token.
            return rest == "#" || t.peek().is_some();
        }
        match t.next() {
            Some(x) if tok == one || tok == x => {}
            _ => return false,
        }
    }
    t.peek().is_none()
}

/// Most producers one wildcard subscription is linked to.
pub const MAX_WILDCARD_PRODUCERS: usize = 256;

/// Query results borrow from the graph: the snapshot guard held by the caller
/// keeps them alive, and cloning every `ContractNode` (with its `PathBuf`) per
/// request is what the formatter never needed.
/// The registry key of an event / topic / queue name: lowercase, and for a
/// *code reference* to an enum or constant member — `Streams.EVENT_CREATED`,
/// `EventMessagingType.EVENT_CREATED`, `typeof Topics.EVENT_CREATED` — just the
/// member (`event_created`), so a producer and a consumer that name the same
/// member through different enums or type expressions share one topic.
/// Conservative on purpose: only a dotted path of identifiers whose first
/// segment starts with an uppercase letter and whose last is CONSTANT_CASE is
/// reduced; a broker literal such as `orders.created` is kept whole.
pub fn normalize_topic_key(raw: &str) -> String {
    topic_spelling(raw).to_lowercase()
}

/// A topic as its site wrote it: [`normalize_topic_key`] without the lowercasing (quotes and
/// `typeof` stripped, a member reference reduced to its member). Display only: the registry
/// still joins on the lowercase key.
pub fn topic_spelling(raw: &str) -> &str {
    let trimmed = raw
        .trim()
        .trim_matches(|c| c == '\'' || c == '"' || c == '`')
        .trim();
    let expr = trimmed.strip_prefix("typeof ").map_or(trimmed, str::trim);
    if is_member_ref(expr) {
        expr.rsplit('.').next().unwrap_or(expr)
    } else {
        expr
    }
}

/// Whether `expr` is spelled like a code reference to an enum or constant member
/// (`Streams.EVENT_CREATED`): a dotted path of identifiers whose first segment starts with an
/// uppercase letter and whose last is CONSTANT_CASE.
pub fn is_member_ref(expr: &str) -> bool {
    let is_ident = |seg: &str| {
        let mut chars = seg.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || c == '$')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
    };
    let mut segments = expr.split('.').peekable();
    let mut count = 0usize;
    let mut first_upper = false;
    let mut last = "";
    while let Some(seg) = segments.next() {
        if !is_ident(seg) {
            return false;
        }
        if count == 0 {
            first_upper = seg.starts_with(|c: char| c.is_ascii_uppercase());
        }
        count += 1;
        if segments.peek().is_none() {
            last = seg;
        }
    }
    count >= 2
        && first_upper
        && last.chars().any(|c| c.is_ascii_alphabetic())
        && last
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// Prefix of a recorded RPC call target naming one method (`=UserService.signUp`):
/// resolved by exact `Service.Method` only, with the resolution's own confidence.
pub const RPC_EXACT_METHOD_PREFIX: char = '=';
/// Same as [`RPC_EXACT_METHOD_PREFIX`], but the service was inferred from a
/// field name rather than read from a client binding: heuristic confidence.
pub const RPC_INFERRED_METHOD_PREFIX: char = '~';
/// A method-level call through a field the calling class does not bind itself
/// but inherits (`^BaseEventGrpcController#commandService.createEvent`):
/// resolved against the base class's [`CLIENT_FIELD_BINDING_PREFIX`] records,
/// falling back to the field-name inference of [`RPC_INFERRED_METHOD_PREFIX`].
pub const RPC_INHERITED_METHOD_PREFIX: char = '^';
/// Not a call: records that the class it is attached to binds a client field
/// (`#commandService=EventCommandService`), so subclasses in other files can
/// resolve calls through it. Never becomes an edge by itself.
pub const CLIENT_FIELD_BINDING_PREFIX: char = '#';
/// Not a call: a string constant a top-level declaration carries
/// (`$USER_COMMAND_METHODS.ADD_BADGE_TO_USER=AddBadgeToUser`, `$USER_SERVICE_NAME=UserService`),
/// so a `@GrpcMethod(...)` argument spelled as an enum member, an `as const`
/// object key or an imported constant can be resolved to its literal across
/// files ([`HANDLER_REF_PREFIX`]). Never becomes an edge by itself.
pub const CONST_VALUE_PREFIX: char = '$';
/// Not a call: the two raw `@GrpcMethod(service, method)` arguments of a server
/// handler (`@'UserService'|USER_COMMAND_METHODS.ADD_BADGE_TO_USER`; literal
/// arguments are kept quoted, a non-literal that starts like a quote is
/// prefixed with `?`, a missing service is empty). Resolved against [`CONST_VALUE_PREFIX`]
/// records when the graph is reconciled. Never becomes an edge by itself.
pub const HANDLER_REF_PREFIX: char = '@';
/// Not a call: a Celery queue route (9.0 T105b), `&<queue>=<task topic>`, on the node of a task
/// decorator (`@app.task(queue="Q")`: Q carries the task) or of one send
/// (`t.apply_async(queue="Q")`: Q carries this send). Read at query time only, as an alias of
/// the queue name: the queue is no topic, so no edge or registry pair joins its sites (a hub
/// would chain every producer on Q to every consumer on Q). Never becomes an edge by itself.
/// A literal `task_routes` dict entry (T105b-2) is `&<queue>~<dotted pattern>` on the first node
/// of the settings file: the pattern is matched against task names at query time.
pub const CELERY_QUEUE_PREFIX: char = '&';

/// A parsed [`HANDLER_REF_PREFIX`] record.
struct HandlerRef<'a> {
    service: &'a str,
    method: &'a str,
    /// `false` when the decorator had no method argument.
    method_written: bool,
}

/// `userService` / `userClient` -> `UserService`; anything else -> `None`.
/// The service a client field is assumed to talk to when nothing binds it.
pub fn service_from_client_field_name(field: &str) -> Option<String> {
    let stem = field
        .strip_suffix("Client")
        .or_else(|| field.strip_suffix("Service"))?;
    if stem.is_empty() || !stem.starts_with(|c: char| c.is_ascii_lowercase()) {
        return None;
    }
    let mut chars = stem.chars();
    let first = chars.next()?.to_ascii_uppercase();
    Some(format!("{first}{}Service", chars.as_str()))
}

/// Lowercase alphanumerics only: `AddBadgeToUser`, `addBadgeToUser` and
/// `ADD_BADGE_TO_USER` fold to the same key.
pub fn fold_rpc_name(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// How a [`ContractGraph::recorded_rpc_callers`] row calls the RPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedCaller {
    /// A recorded call of the method itself.
    Method,
    /// A client constructed for the method's service, with no method-level
    /// call recorded in its file and no client field bound in it (a Go
    /// `NewXClient`, a Python stub): it may call the method.
    ServiceClient,
    /// A class that binds a client field to the method's service
    /// (`#field=Service`) while neither it nor a direct subclass calling
    /// through the field has a resolved call of the method: it holds a client,
    /// no call of the method was found (a subclass two levels down is not
    /// seen: its record names only its own parent).
    BoundClient,
}

/// One recorded RPC call resolved the way `reconcile_edges` resolves it
/// (client binding, inherited field, field-name inference), without the RPC
/// having to be declared: see [`RpcRecordResolver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRpcRecord {
    /// `[pkg.]Service.method` as the call names it for a method-level call,
    /// `[pkg.]Service` for a service-level client.
    pub target: String,
    pub method_level: bool,
    /// [`EdgeConfidence::Exact`] when the service was read from a client
    /// binding, [`EdgeConfidence::Heuristic`] when inferred from a field name.
    pub confidence: EdgeConfidence,
    /// `Service.Method` as a `.proto` of the graph declares it, when exactly
    /// one declared RPC folds to the same service and method.
    pub declared: Option<CompactStr>,
}

/// Resolves recorded RPC call records (`=`, `~`, `^` and plain service
/// records) against one graph's client field bindings: built once by
/// [`ContractGraph::rpc_record_resolver`], then asked per record.
pub struct RpcRecordResolver<'g> {
    class_fields: reconcile::ClassFields<'g>,
    /// (folded bare service, folded method) -> declared `Service.Method`s.
    declared: HashMap<(String, String), Vec<CompactStr>>,
    /// Every `$` string constant: path -> (repository, value).
    consts: HashMap<&'g str, Vec<(RepoId, &'g str)>>,
}

/// How [`ContractGraph::find_dependents_matched`] found its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependentsMatch {
    /// Files importing `target` (or a subpath of it) — structural.
    Import,
    /// `target` is a declared symbol: files importing its declaring package.
    DeclaringPackage,
    /// Callers linked to `target` by a `CallsRpc` / `Implements` edge.
    GraphEdge,
    /// Last resort: import strings merely *containing* `target` — a heuristic.
    Substring,
    /// Nothing matched.
    None,
}

#[derive(Debug, Clone, Serialize)]
pub struct GrpcTrace<'g> {
    pub target: CompactStr,
    pub proto_definition: Option<&'g ContractNode>,
    /// Each stub paired with the confidence of the match that linked it to
    /// the proto definition (bare-name scan vs. an exact `CallsRpc` edge).
    pub client_stubs: Vec<(&'g ContractNode, EdgeConfidence)>,
    /// Each handler paired with the confidence of the match that linked it
    /// to the proto definition (bare-name scan vs. an exact `Implements` edge).
    pub server_handlers: Vec<(&'g ContractNode, EdgeConfidence)>,
    /// Handlers (by node id) declared with enum members / constants whose
    /// literals resolved to exactly one RPC: the proto RPC name to show in
    /// place of the raw decorator expression.
    pub handler_rpc_names: HashMap<NodeId, CompactStr>,
    /// The decorator arguments of those handlers as written
    /// (`USER_SERVICE_NAME, USER_COMMAND_METHODS.ADD_BADGE_TO_USER`), for the
    /// "declared as" text. Absent for a handler without a recorded decorator.
    pub handler_declared_as: HashMap<NodeId, String>,
    /// When the target is a method: callers linked to the method's *service*
    /// (a client constructed for it, `getService<UserServiceClient>(…)`)
    /// without the called method being resolved, in files with no resolved
    /// call. They may or may not call this method; the formatter says so
    /// instead of presenting `client_stubs` as complete.
    pub service_level_clients: Vec<(&'g ContractNode, EdgeConfidence)>,
    /// `.proto` services/methods whose name merely contains the target
    /// (`CreateEventNode` for `CreateEvent`), left out because a symbol
    /// matched exactly. Listed so the answer says what it did not trace.
    pub related_rpcs: Vec<&'g ContractNode>,
    /// Number of source files in the index searched during this trace.
    pub files_scanned: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ImpactFlow<'g> {
    pub target: CompactStr,
    /// The normalized topic key the target was matched as: `event.created`
    /// is tried as `event_created` when nothing matches it as written.
    pub key: CompactStr,
    pub upstream_producers: Vec<&'g ContractNode>,
    pub topics: Vec<&'g ContractNode>,
    pub downstream_consumers: Vec<&'g ContractNode>,
    pub related_sagas: Vec<&'g ContractNode>,
    /// Hops past the first: producers a consumer reached on the previous hop
    /// publishes through, found by the chain engine (`contracts::flow`): through
    /// resolved calls (ids in `call_linked_producers`), else declared in the
    /// consumer's own file (the 8.x rule, a handler that re-emits).
    pub downstream_producers: Vec<&'g ContractNode>,
    /// Consumers (or sagas) the walk reached but did not expand because the
    /// depth limit was hit: a higher `depth` would follow them. Nothing is
    /// claimed about what lies past them. Sorted by location, then id.
    pub unexpanded: Vec<&'g ContractNode>,
    /// Consumers (or sagas) the walk did expand (`depth >= 2`) and found no
    /// resolved onward publish for: a real end of the statically resolved
    /// chain, or a hop whose publish name is resolved at runtime. Sorted by
    /// location.
    pub chain_end: Vec<&'g ContractNode>,
    /// Ids (sorted) of the `downstream_producers` reached through a resolved call
    /// path (`Calls` edges); the others are linked by the same-file fallback.
    pub call_linked_producers: Vec<NodeId>,
    /// Sites linked to the target by a wildcard (9.0 T19), each with the key it matched through:
    /// for a concrete target, the consumers of the wildcard subscription that covers it
    /// (`kitchen.accepted` heard through `kitchen.*`); for a wildcard target, the producers of the
    /// concrete subjects it covers. Always `heuristic` (a link by pattern).
    pub via_keys: BTreeMap<NodeId, CompactStr>,
    /// A wildcard target matched more concrete producers than [`MAX_WILDCARD_PRODUCERS`]: the rest
    /// are not listed.
    pub wildcard_cut: bool,
    /// Sites listed because a Celery queue route carries them (9.0 T105b), each with the task it
    /// carries: a task routed to the target queue by its decorator, a send routed there by
    /// `queue=`. A site registered on the target itself is not in the map.
    pub queue_tasks: BTreeMap<NodeId, CompactStr>,
    /// The sites of [`Self::queue_tasks`] that only a `task_routes` pattern carries (9.0
    /// T105b-2): matched by a task's dotted name, so `heuristic`.
    pub queue_patterns: BTreeSet<NodeId>,
    /// The target is a queue a `task_routes` entry names, whether or not a task matches it (so
    /// it is no substring query).
    pub queue_known: bool,
    /// The target named no topic and no Celery queue, so the rows are on the topics whose key
    /// merely contains it (sorted keys; empty for an exact or wildcard match).
    pub contains_only: Vec<CompactStr>,
    /// Number of source files in the index searched during this flow trace.
    pub files_scanned: usize,
}

/// Whether an impacted element lives in the service that owns the changed
/// contract. The graph has no "service" field, so the
/// service is the root (`repo_id`): see [`ContractGraph::impact_matrix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ImpactScope {
    /// Another root than the owner's, or no root at all.
    External,
    /// The owner's root.
    Internal,
}

impl ImpactScope {
    pub fn label(self) -> &'static str {
        match self {
            ImpactScope::External => "EXTERNAL",
            ImpactScope::Internal => "INTERNAL",
        }
    }
}

/// How an impacted element relates to the changed contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ImpactRole {
    /// Implements the gRPC method/service.
    Handler,
    /// Calls the gRPC method, or binds a client to its service.
    Client,
    /// Produces onto a matched topic.
    Producer,
    /// A matched topic / stream / queue.
    Topic,
    /// Consumes a matched topic (directly or through `depth` hops).
    Consumer,
    /// A saga reached by the matched events.
    Saga,
}

impl ImpactRole {
    pub fn label(self) -> &'static str {
        match self {
            ImpactRole::Handler => "handler",
            ImpactRole::Client => "client",
            ImpactRole::Producer => "producer",
            ImpactRole::Topic => "topic",
            ImpactRole::Consumer => "consumer",
            ImpactRole::Saga => "saga",
        }
    }
}

/// One row of an [`ImpactMatrix`].
#[derive(Debug, Clone, Serialize)]
pub struct ImpactRow<'g> {
    pub node: &'g ContractNode,
    pub role: ImpactRole,
    pub scope: ImpactScope,
    /// Confidence of the edge that links `node` to `via` (gRPC rows) or of
    /// the topic match (async rows).
    pub confidence: EdgeConfidence,
    /// Contract node the row is linked through: the proto method it
    /// implements/calls, or its service for a service-level client; for a
    /// call-site producer row (9.0), the declaration that makes the call. `None`
    /// for a direct name match with no edge and for other async rows.
    pub via: Option<&'g ContractNode>,
    /// The one broker the row's site is known to talk to, shown as a `broker:` qualifier on the
    /// name (`rabbitmq:orders`) like a topic hub's. `None` for gRPC rows, for a topic hub (its
    /// name already carries it), for a site whose broker is not statically known, and for a
    /// site known on several brokers.
    pub broker: Option<Broker>,
    /// With `broker`: the site is named after its channel (`orders`), so the renderer writes
    /// `kafka:orders`; a function or class (`startBilling`) is written `startBilling (kafka)`,
    /// which no reader takes for a channel name.
    pub channel_named: bool,
    /// The wildcard the row is linked through (9.0 T19): the subscription that covers a concrete
    /// target, or the concrete subject a wildcard target covers. `None` for a direct match.
    pub via_key: Option<CompactStr>,
    /// The task a Celery queue route links the row to (9.0 T105b): `ovens` lists the producers
    /// of the tasks the queue carries, and says which task each is. `None` for a direct match.
    pub queue_task: Option<CompactStr>,
    /// A consumer row's handler (`Class.method`): the callable its site is attached to, or,
    /// when that handler reaches no publish and was not kept, the one the file's facts say
    /// holds the site. `None` at module level or on a class-level decorator.
    pub handler: Option<CompactStr>,
}

/// Impact matrix of a change to a gRPC method/service or an async event.
/// `rows` are deduplicated and totally ordered.
#[derive(Debug, Clone, Serialize)]
pub struct ImpactMatrix<'g> {
    pub target: CompactStr,
    /// The `.proto` declarations the target resolved to.
    pub contracts: Vec<&'g ContractNode>,
    /// Roots that own the changed contract(s), sorted. Empty when no owner
    /// could be determined, in which case every row is `External`.
    pub owner_roots: Vec<RepoId>,
    pub rows: Vec<ImpactRow<'g>>,
    /// An event matched (topics or consumers) but none of its producers was
    /// resolved — a SQL trigger, a runtime-built topic name, a config-driven
    /// publisher. Said explicitly rather than shown as an empty column.
    pub no_producer_resolved: bool,
    /// Producers or topics matched but no consumer was resolved.
    pub no_consumer_resolved: bool,
    /// The walk continued past the first hop through producers found in a
    /// consumer's file ([`ImpactFlow::downstream_producers`]).
    pub file_linked_hops: bool,
    /// The walk continued past the first hop through resolved calls from a
    /// consumer to a publish ([`ImpactFlow::call_linked_producers`]).
    pub call_linked_hops: bool,
    /// Hops requested (clamped), for the depth-limit note.
    pub depth: usize,
    /// See [`ImpactFlow::unexpanded`], without nodes in test files.
    pub unexpanded: Vec<&'g ContractNode>,
    /// See [`ImpactFlow::chain_end`], without nodes in test files.
    pub chain_end: Vec<&'g ContractNode>,
    /// The event is indexed but every node of it is hidden (test files), so the
    /// notes cannot say "indexed" about anything the rows show.
    pub event_only_in_tests: bool,
    /// Rows left out because `hide` judged their node a test file.
    pub hidden_rows: usize,
    /// See [`ImpactFlow::wildcard_cut`].
    pub wildcard_cut: bool,
    /// The rows come in part from Celery queue routes (see [`ImpactFlow::queue_tasks`]).
    pub queue_routes: bool,
    /// Some of those rows come from a `task_routes` pattern (see [`ImpactFlow::queue_patterns`]).
    pub queue_patterns: bool,
    /// See [`ImpactFlow::contains_only`].
    pub contains_only: Vec<CompactStr>,
}

/// In-memory graph of polyglot architecture contracts and dependencies.
#[derive(Debug, Clone, Default)]
pub struct ContractGraph {
    // `BTreeMap`, not `HashMap`: std's `HashMap` uses a per-process-random `SipHash`
    // seed (`RandomState`), so iterating `.values()` — done below to resolve an
    // ambiguous target (multiple proto methods sharing a bare name, multiple RPC
    // call candidates, `analyze_grpc`'s anchor scan) — visits nodes in a different
    // order on every process run even for byte-identical input. `BTreeMap` iterates
    // in sorted `NodeId` order, which is itself deterministic (ids are assigned
    // sequentially while folding files in the indexer's now-sorted crawl order), so
    // "first candidate encountered" becomes reproducible instead of a coin flip
    // seeded at process start (idempotence invariant I1).
    nodes: BTreeMap<NodeId, ContractNode>,
    edges: Vec<ContractEdge>,

    // O(1) in-memory indices
    name_to_nodes: HashMap<CompactStr, Vec<NodeId>>,
    package_to_nodes: HashMap<CompactStr, Vec<NodeId>>,
    file_to_nodes: HashMap<FilePath, Vec<NodeId>>,
    fqcn_to_node: HashMap<CompactStr, Vec<NodeId>>,
    reverse_deps: HashMap<CompactStr, Vec<NodeId>>,
    topic_producers: HashMap<CompactStr, Vec<NodeId>>,
    topic_consumers: HashMap<CompactStr, Vec<NodeId>>,
    /// Per topic key, the spelling each registered site wrote it with (see [`topic_spelling`]).
    /// Display only, read through `topic_display`; pruned with the site by `patch_files`. A site
    /// added by `add_edge` records none and has no say.
    topic_spellings: HashMap<CompactStr, Vec<(NodeId, CompactStr)>>,
    /// Per topic key and site, the brokers a producer / consumer is statically known to talk
    /// to (a [`Broker::bit`] mask). A site with no entry has an unknown broker. Never read
    /// for display: the topic pass partitions a name's sites by it (see `broker`).
    producer_brokers: HashMap<CompactStr, HashMap<NodeId, u32>>,
    consumer_brokers: HashMap<CompactStr, HashMap<NodeId, u32>>,
    /// The broker of a node that is itself one site of a broker interaction (a TypeScript call
    /// site named after its topic); read only to tell the topic rows of a query apart.
    node_brokers: HashMap<NodeId, Broker>,
    /// Hubs `(key, broker)` whose wildcard subscription was cut at [`MAX_WILDCARD_PRODUCERS`]
    /// by the last topic pass. Counted in `IndexHealth`, shown by `doctor`.
    wildcard_capped: BTreeSet<(CompactStr, Option<Broker>)>,
    rpc_calls: Vec<(NodeId, CompactStr)>,
    /// Producer / consumer nodes registered by a heuristic source (declarative
    /// patterns by default): their topic edges are `heuristic`, not `exact`.
    heuristic_topic_nodes: HashSet<NodeId>,
    /// Handlers whose `@GrpcMethod(...)` arguments resolved to exactly one RPC
    /// of a declared proto service (`Service.Method`). Derived by
    /// `reconcile_edges`, never stored incrementally.
    handler_rpc_names: HashMap<NodeId, CompactStr>,

    /// What changed since the last reconcile (nodes added and removed, fact
    /// keys touched), read by `reconcile_delta` to recompute only the edges
    /// those changes can reach. Not part of the graph's content.
    journal: delta::ReconcileJournal,
    /// gRPC declarations by the names the `Implements` / `CallsRpc` passes
    /// look them up by, kept current by `add_node` / `remove_nodes`, so a
    /// delta finds a changed handler's or call's candidates without a scan.
    grpc_index: delta::GrpcIndex,

    /// Raw call facts per file (see `calls`), dropped with their file by `patch_files`.
    call_facts: BTreeMap<FilePath, calls::FileCallFacts>,
    /// Payload facts per file (9.0 T11, see `payload`), dropped with their file by `patch_files`.
    payload_facts: BTreeMap<FilePath, std::sync::Arc<payload::FilePayloads>>,
    /// `Callable` nodes and `Calls` edges, rebuilt from `call_facts` after every
    /// reconcile. Kept apart from `nodes` / `edges`: no index or delta rule sees them.
    derived_calls: calls::DerivedCalls,
    /// Set by every change the calls layer reads (`call_facts`, a producer or consumer
    /// registered on a node of a file with call facts); cleared by `derive_calls`.
    calls_dirty: bool,
    /// `[[engines.calls.dispatch]]`, compiled (see `dispatch`): set once by the indexer before
    /// the first derive, carried by every clone of the graph.
    dispatch: std::sync::Arc<Vec<dispatch::CompiledRule>>,
    /// Configured dispatch rules the engine does not read (invalid, or past the cap).
    dispatch_ignored: usize,
    /// `[[engines.calls.mark]]`, compiled (see `marks`): set once by the indexer like `dispatch`.
    marks: std::sync::Arc<Vec<marks::CompiledMark>>,
    /// Workspace roots the `path` selector of a mark rule is relative to.
    mark_roots: std::sync::Arc<Vec<std::path::PathBuf>>,
    /// Configured mark rules the engine does not read (invalid, or past the cap).
    marks_ignored: usize,
    /// Test override of [`MAX_DERIVED_CALL_SITES`] (0: the constant).
    call_site_budget: usize,
    /// Test override of [`MAX_STRUCTURAL_PAIRS`] (0: the constant).
    structural_pair_budget: usize,

    next_node_id: u32,
}

impl ContractGraph {
    /// Hard ceiling on `analyze_impact_with_depth`'s hop count. Bounds the BFS
    /// walk independent of cycle detection — a caller passing an inflated depth
    /// on a very connected mesh should not turn "impact analysis" into "flood
    /// the payload budget", mirroring the other bounded-traversal caps in this
    /// crate (AST nesting depth, query cursor step limit).
    pub const MAX_IMPACT_DEPTH: usize = 5;

    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    #[inline]
    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }

    #[inline]
    pub fn file_count(&self) -> usize {
        self.file_to_nodes.len()
    }

    /// A reconciled node, or a derived `Callable` (ids from [`CALLABLE_ID_BASE`]).
    pub fn get_node(&self, id: NodeId) -> Option<&ContractNode> {
        match id.checked_sub(CALLABLE_ID_BASE) {
            Some(k) => self.derived_calls.callables.get(k as usize),
            None => self.nodes.get(&id),
        }
    }

    #[inline]
    pub fn all_nodes(&self) -> impl Iterator<Item = &ContractNode> {
        self.nodes.values()
    }

    #[inline]
    pub fn all_edges(&self) -> &[ContractEdge] {
        &self.edges
    }

    pub fn get_nodes_for_file(&self, path: &Path) -> &[NodeId] {
        self.file_to_nodes
            .get(path)
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }
}
