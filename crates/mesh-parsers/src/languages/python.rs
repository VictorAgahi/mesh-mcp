use super::py_brokers::{self, Claim};
use super::py_calls::bind_locals;
use super::py_celery::CeleryGate;
use super::py_signals;
use super::py_views::DjangoViews;
use super::FileIndex;
use mesh_core::member_consts::{
    constant_is_a_name, literal_is_credential, member_is_credential_named,
};
use mesh_core::CelerySite;
use mesh_core::{Broker, CompactStr, ContractNode, FilePath, NodeKind, RepoId};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use tree_sitter::{Node, Parser, Tree};

/// A single native import reference found while walking the tree.
///
/// `target` is the name pushed as the dependency's edge target (the name as
/// declared at the source, e.g. the original symbol for an aliased import).
/// `search_text` is what is looked up in a node's body text to decide whether
/// that specific node actually uses the import (the local alias when one is
/// present, since that is what the code underneath the import actually
/// references). `module_like` mirrors the TypeScript extractor's heuristic
/// (`languages/mod.rs` ~185-205): a relative import (`from .x import y`) or a
/// wildcard import cannot be reliably matched against a body substring, so it
/// is treated as used everywhere in the file rather than silently dropped.
struct ImportRef {
    target: String,
    search_text: String,
    module_like: bool,
}

/// Native import and event relations extracted alongside the node list,
/// keyed by the *local* index into the sibling `Vec<ContractNode>` returned
/// from the same call — the same shape `languages/mod.rs::FileIndex` uses for
/// `.dependencies` / `.producers` / `.consumers`, so wiring this into the
/// `PolyglotIndexer::extract` Python branch is a direct `extend`.
#[derive(Debug, Default)]
pub struct PythonRelations {
    pub dependencies: Vec<(usize, CompactStr)>,
    pub producers: Vec<(usize, CompactStr)>,
    pub consumers: Vec<(usize, CompactStr)>,
    /// `(caller node index, target RPC service name)` — a
    /// `grpc_tools.protoc`-generated `<Service>Stub(channel)` construction
    /// site, attributed to its smallest enclosing declaration. Feeds
    /// `ContractGraph::add_rpc_call` -> `reconcile_edges`'s `CallsRpc` edges,
    /// the same client-side signal Go/TypeScript/C#/Kotlin already emit —
    /// Python had none at all, so a Python gRPC client was invisible to
    /// `find_dependents`/`analyze_grpc` even when the service it called was
    /// indexed correctly on the server side.
    pub rpc_calls: Vec<(usize, CompactStr)>,
    /// The broker a `producers` / `consumers` entry is statically known to talk to (the Kafka
    /// calls whose receiver is bound to a Kafka client; the rest is not known).
    pub producer_brokers: Vec<(usize, Broker)>,
    pub consumer_brokers: Vec<(usize, Broker)>,
    /// RabbitMQ, Redis, NATS, SQS / SNS, Pub/Sub and the Kafka gaps (9.0 T8c), registered by
    /// `py_brokers::apply` once the nodes are in the file index.
    pub(crate) brokers: py_brokers::Scan,
    /// The Celery apps this file defines and its sites waiting on an imported one (9.0 T33).
    pub celery: mesh_core::CelerySource,
    /// The producers that sit on a call, each with the line of its `delay` / `apply_async` /
    /// `produce` token (9.0 T104c); see [`apply_call_sites`].
    pub(crate) call_sites: Vec<CallSite>,
    /// `(index into consumers, row of the connect token)` of each `signal.connect(handler)`
    /// (9.0 T104d); see [`apply_signal_consumers`].
    pub(crate) connects: Vec<(usize, usize)>,
}

/// A producer call: the node it is attributed to moves from the enclosing function (whose def
/// line a coverage candidate three lines away never binds) to the line of the call.
#[derive(Debug, Clone)]
pub(crate) struct CallSite {
    /// Index into [`PythonRelations::producers`].
    pub producer: usize,
    /// 1-based row of the method token, where a coverage regex hits.
    pub line: usize,
    /// `delay` / `apply_async` (a Celery queue) rather than a stream `produce` / `send`.
    pub queue: bool,
    /// A Django `signal.send(sender=..)`: an in-process site, not a stream.
    pub signal: bool,
    /// The queue a literal `queue=` routes this send to (9.0 T105b), see [`send_queue`].
    pub queue_name: Option<CompactStr>,
}

/// The names a Celery `task_routes` setting goes by (module level or `<x>.conf.<name>`).
const TASK_ROUTES_NAMES: [&str; 3] = ["task_routes", "CELERY_TASK_ROUTES", "CELERY_ROUTES"];

/// The `rpc_calls` record of a Celery queue route ([`mesh_core::CELERY_QUEUE_PREFIX`]).
pub(crate) fn queue_record(queue: &str, task: &str) -> CompactStr {
    CompactStr::new(format!("{}{queue}={task}", mesh_core::CELERY_QUEUE_PREFIX))
}

/// The `rpc_calls` record of a task's own `name=` (`&~<name>`, no queue): the task node declares
/// that dotted name, so a `task_routes` key may name it. A name that is no override (the function
/// name), has no dot or is credential-shaped gives none.
pub(crate) fn declared_name_record(func: &str, task: &str) -> Option<CompactStr> {
    (task != func && task.contains('.') && !literal_is_credential(task))
        .then(|| CompactStr::new(format!("{}~{task}", mesh_core::CELERY_QUEUE_PREFIX)))
}

/// A `queue=` value worth a route record: a name that is no credential-shaped literal and holds
/// neither separator of the record (`=`) nor of the `~` pattern form.
fn usable_queue(queue: String) -> Option<CompactStr> {
    (!queue.is_empty() && !queue.contains(['=', '~']) && !literal_is_credential(&queue))
        .then(|| CompactStr::new(queue))
}

/// The marker of a send whose `queue=` is present but names no usable literal: the record
/// `&=<task>` matches no queue, and tells the decorator route the send is routed elsewhere. The
/// refused text is never stored.
fn routed_elsewhere() -> CompactStr {
    CompactStr::default()
}

/// What a `queue=` keyword of `args` says: the usable literal, or [`routed_elsewhere`] when it
/// is present but is a variable, an f-string, empty or credential-shaped.
fn queue_keyword(args: Node, source: &[u8]) -> Option<CompactStr> {
    let mut cursor = args.walk();
    let present = args.named_children(&mut cursor).any(|arg| {
        arg.kind() == "keyword_argument"
            && arg
                .child_by_field_name("name")
                .is_some_and(|n| n.utf8_text(source) == Ok("queue"))
    });
    present.then(|| {
        PythonExtractor::keyword_literal(args, source, "queue")
            .and_then(usable_queue)
            .unwrap_or_else(routed_elsewhere)
    })
}

/// The queue a send routes to: `queue=` of its own `apply_async`, else the outermost `queue=` of a
/// `.set(..)` / `.signature(..)` / `.subtask(..)` the send is chained on. A `queue=` that is no
/// usable literal gives the [`routed_elsewhere`] marker. A `.delay(queue=..)` passes `queue` to
/// the TASK and routes nothing. A signature that is no send of its own (it sits in a canvas:
/// `chain(x.s(1).set(queue=..), ..)`) is routed by what it carries: any `queue=` on its
/// `.signature(..)` or on a `.set(..)` above it, usable or not, is the marker. The keywords of
/// `x.s(..)` / `x.si(..)` are task kwargs: never a route, never the marker.
fn send_queue(call: Node, source: &[u8]) -> Option<CompactStr> {
    let func = call.child_by_field_name("function")?;
    let method = func
        .child_by_field_name("attribute")?
        .utf8_text(source)
        .ok()?;
    let own = call
        .child_by_field_name("arguments")
        .and_then(|a| queue_keyword(a, source));
    if matches!(method, "s" | "si" | "signature") {
        // The site is a signature itself, in a canvas.
        let mut cur = call;
        // `s(.., queue=..)` / `si(..)` hand `queue` to the task: no routing option.
        let mut routed = method == "signature" && own.is_some();
        while let Some(attr) = cur
            .parent()
            .filter(|p| p.kind() == "attribute")
            .filter(|p| p.child_by_field_name("object").map(|o| o.id()) == Some(cur.id()))
            .filter(|p| {
                p.child_by_field_name("attribute")
                    .and_then(|a| a.utf8_text(source).ok())
                    == Some("set")
            })
        {
            let Some(set_call) = attr.parent().filter(|g| g.kind() == "call") else {
                break;
            };
            routed |= set_call
                .child_by_field_name("arguments")
                .and_then(|a| queue_keyword(a, source))
                .is_some();
            cur = set_call;
        }
        return routed.then(routed_elsewhere);
    }
    if method == "apply_async" && own.is_some() {
        return own;
    }
    let mut obj = func.child_by_field_name("object")?;
    while obj.kind() == "call" {
        let f = obj.child_by_field_name("function")?;
        let wrapper = f.child_by_field_name("attribute")?.utf8_text(source).ok()?;
        let queue = obj
            .child_by_field_name("arguments")
            .and_then(|a| queue_keyword(a, source));
        match wrapper {
            "set" | "signature" | "subtask" if queue.is_some() => return queue,
            // `s(.., queue=..)` hands `queue` to the task: it routes nothing.
            "set" | "signature" | "subtask" | "s" | "si" => {}
            _ => return None,
        }
        obj = f.child_by_field_name("object")?;
    }
    None
}

/// The node of a producer call, named after its topic as `py_brokers::apply` and the TypeScript
/// call sites do; `template` is any node of the file.
pub(crate) fn call_site_node(
    template: &ContractNode,
    topic: CompactStr,
    line: usize,
    queue: bool,
) -> ContractNode {
    site_node(
        template,
        topic,
        line,
        queue,
        if queue {
            "python celery producer call"
        } else {
            "python stream producer call"
        },
    )
}

fn site_node(
    template: &ContractNode,
    topic: CompactStr,
    line: usize,
    queue: bool,
    signature: &str,
) -> ContractNode {
    ContractNode {
        id: 0,
        name: topic,
        kind: if queue {
            NodeKind::Queue
        } else {
            NodeKind::EventStream
        },
        file_path: template.file_path.clone(),
        line_start: line,
        line_end: line,
        package: template.package.clone(),
        repo_id: template.repo_id,
        signature: Some(CompactStr::new(signature)),
        docstring: None,
    }
}

/// Registers the call-site nodes of `sites` in `out`, whose `nodes` the Python extractor has
/// already filled: the producer pair moves to the new node. Consumers stay on their function,
/// the handler a subscription runs.
pub(crate) fn apply_call_sites(sites: Vec<CallSite>, out: &mut FileIndex) {
    let Some(template) = out.nodes.first().cloned() else {
        return;
    };
    for site in sites {
        let Some((_, topic)) = out.producers.get(site.producer) else {
            continue;
        };
        let node = if site.signal {
            site_node(
                &template,
                topic.clone(),
                site.line,
                false,
                "django signal send",
            )
        } else {
            call_site_node(&template, topic.clone(), site.line, site.queue)
        };
        out.nodes.push(node);
        out.producers[site.producer].0 = out.nodes.len() - 1;
        if let (Some(queue), Some((_, topic))) =
            (&site.queue_name, out.producers.get(site.producer))
        {
            let record = queue_record(queue, topic);
            out.rpc_calls.push((out.nodes.len() - 1, record));
        }
        if site.signal {
            out.node_brokers.push((out.nodes.len() - 1, Broker::InProc));
        }
    }
}

/// Registers the node of each `signal.connect(handler)` in `out`: a consumer site named after the
/// signal at the line of the `connect` token, the in-process site `CallFacts::entry_refs` anchors
/// on the handler. The function that registers it keeps no consumer.
pub(crate) fn apply_signal_consumers(sites: &[(usize, usize)], out: &mut FileIndex) {
    let Some(template) = out.nodes.first().cloned() else {
        return;
    };
    for &(consumer, line) in sites {
        let Some((_, topic)) = out.consumers.get(consumer) else {
            continue;
        };
        let node = site_node(
            &template,
            topic.clone(),
            line,
            false,
            "django signal connect",
        );
        out.nodes.push(node);
        out.consumers[consumer].0 = out.nodes.len() - 1;
        out.node_brokers.push((out.nodes.len() - 1, Broker::InProc));
    }
}

/// The broker of the producers / consumers the shape-based reader registered on a claimed call,
/// and the call lines of its producers.
#[derive(Default)]
struct BrokerTags {
    producers: Vec<(usize, Broker)>,
    consumers: Vec<(usize, Broker)>,
    sites: Vec<CallSite>,
}

/// The module-level assignments by target text, each name's right-hand sides in file order:
/// built once per file, so a name is looked up, not searched for.
type Module<'t> = HashMap<String, Vec<Node<'t>>>;

/// What a function says about one name.
enum Local {
    /// Bound once, to this string literal.
    Literal(String),
    /// Bound to anything else, or more than once: no topic, and never the module's value.
    Unresolved,
    /// Declared `global` and only read: the module's name.
    Module,
}

/// The names one function binds, chained to the enclosing function's (innermost first). A scope
/// is built once per function body and borrows its parent, so a nested function costs its own
/// names only. The chain is as deep as the function nesting, which `visit_node` bounds.
struct Scope<'a> {
    names: HashMap<String, Local>,
    parent: Option<&'a Scope<'a>>,
}

impl Scope<'_> {
    /// `None`: not bound by an enclosing function (the module's name, if any). `Some(None)`:
    /// bound to no literal. `Some(Some(v))`: bound to the literal `v`.
    fn get(&self, name: &str) -> Option<Option<&str>> {
        let mut scope = Some(self);
        while let Some(s) = scope {
            match s.names.get(name) {
                Some(Local::Literal(v)) => return Some(Some(v)),
                Some(Local::Unresolved) => return Some(None),
                Some(Local::Module) => return None,
                None => scope = s.parent,
            }
        }
        None
    }
}

/// Whether a local string literal may name a topic at a call site: where the call names a topic
/// (a claimed client, a `topic=` keyword, `subscribe`), always; where it only has several
/// positional arguments (`q.send(value, key)`: the first may be a payload), only for a local
/// whose own name says topic; otherwise never (`ws.send(msg)` sends `msg`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Gate {
    Never,
    TopicNamed,
    Always,
}

/// Whether `name` is, or ends after an `_` in, one of `words` (lowercase), case-insensitive.
fn ends_in_word(name: &str, words: &[&str]) -> bool {
    let lower = name.to_ascii_lowercase();
    words.iter().any(|w| {
        lower
            .strip_suffix(w)
            .is_some_and(|r| r.is_empty() || r.ends_with('_'))
    })
}

/// What resolving a name at one call site reads: the module's assignments, the enclosing
/// functions' bindings, and the [`Gate`] for local literals.
#[derive(Clone, Copy)]
struct Ctx<'a, 't> {
    module: &'a Module<'t>,
    scope: &'a Scope<'a>,
    literals: Gate,
}

impl<'t> Ctx<'_, 't> {
    fn local(&self, name: &str) -> Option<Option<String>> {
        self.scope.get(name).map(|v| {
            v.filter(|_| match self.literals {
                Gate::Always => true,
                Gate::TopicNamed => Self::topic_like_name(name),
                Gate::Never => false,
            })
            .map(str::to_string)
        })
    }

    /// A name with a topic word anywhere in it, split on `_` and camelCase (`topic_id`,
    /// `topicName`, `ordersTopic`, `routing_key`): `topic`, `subject`, `channel`, `queue`,
    /// `stream` (plural too). `value`, `msg`, `payload`, `data` and `key` carry none.
    fn topic_like_name(name: &str) -> bool {
        let mut words: Vec<String> = Vec::new();
        let chars: Vec<char> = name.chars().collect();
        let mut cur = String::new();
        for (i, &c) in chars.iter().enumerate() {
            let boundary = c == '_'
                || (c.is_ascii_uppercase()
                    && i > 0
                    && (chars[i - 1].is_ascii_lowercase()
                        || chars[i - 1].is_ascii_digit()
                        || chars.get(i + 1).is_some_and(char::is_ascii_lowercase)));
            if boundary && !cur.is_empty() {
                words.push(std::mem::take(&mut cur));
            }
            if c != '_' {
                cur.push(c.to_ascii_lowercase());
            }
        }
        if !cur.is_empty() {
            words.push(cur);
        }
        words.windows(2).any(|w| w[0] == "routing" && w[1] == "key")
            || words.iter().any(|w| {
                matches!(
                    w.as_str(),
                    "topic"
                        | "topics"
                        | "subject"
                        | "subjects"
                        | "channel"
                        | "channels"
                        | "queue"
                        | "queues"
                        | "stream"
                        | "streams"
                )
            })
    }

    fn assigned(&self, name: &str) -> &[Node<'t>] {
        self.module.get(name).map_or(&[], Vec::as_slice)
    }
}

pub struct PythonExtractor;

impl PythonExtractor {
    /// Test/ad-hoc entry point: parses `content` itself. Production indexing goes
    /// through [`Self::extract_with_relations`] via `PolyglotIndexer`, which parses
    /// once with `AstGuard::parse_with` so a parse failure is visible instead of
    /// silently producing an empty result indistinguishable from a legitimately
    /// empty file.
    pub fn extract(
        file_path: &Path,
        content: &str,
        repo_id: RepoId,
        parser: &mut Parser,
    ) -> Vec<ContractNode> {
        let Some(tree) = parser.parse(content, None) else {
            return Vec::new();
        };
        Self::extract_with_relations(file_path, content, repo_id, &tree).0
    }

    /// Same nodes as `extract`, plus native import dependencies (`import x`,
    /// `from x import y`, relative `from .x import y`) and native event
    /// producer/consumer detection (`confluent_kafka`, `aiokafka`, Celery
    /// `@shared_task` / `@app.task` / `.delay()` / `.apply_async()`, gated on the file's imports:
    /// see `py_celery`).
    pub fn extract_with_relations(
        file_path: &Path,
        content: &str,
        repo_id: RepoId,
        tree: &Tree,
    ) -> (Vec<ContractNode>, PythonRelations) {
        let file_path: FilePath = Arc::from(file_path);
        let mut nodes = Vec::new();
        let mut imports: Vec<ImportRef> = Vec::new();
        let mut relations = PythonRelations::default();
        let root = tree.root_node();
        let source_bytes = content.as_bytes();
        let module = Self::module_assignments(root, source_bytes);
        let package_name = mesh_core::detect_service_package(&file_path, None);

        let mut module_idx: Option<usize> = None;
        let brokers = py_brokers::scan(tree, content);
        let celery = CeleryGate::scan(tree, source_bytes);
        let django = DjangoViews::scan(tree, source_bytes);
        let signals = py_signals::Signals::scan(tree, source_bytes);
        let mut tags = BrokerTags::default();
        Self::visit_node(
            root,
            source_bytes,
            &file_path,
            repo_id,
            &package_name,
            None,
            &module,
            &mut nodes,
            &mut imports,
            &mut relations.producers,
            &mut relations.consumers,
            &mut relations.rpc_calls,
            &mut module_idx,
            &brokers,
            &celery,
            &django,
            &signals,
            &mut tags,
            &mut relations.connects,
            &mut relations.celery.sites,
            &Scope {
                names: HashMap::new(),
                parent: None,
            },
            0,
        );
        relations.call_sites = tags.sites;
        relations.producer_brokers = tags.producers;
        relations.consumer_brokers = tags.consumers;
        relations.brokers = brokers;
        relations.celery.apps = celery.apps().into_iter().map(CompactStr::new).collect();

        if nodes.is_empty() && !content.trim().is_empty() {
            let stem = file_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("module");
            let line_count = content.lines().count().max(1);
            nodes.push(ContractNode {
                id: 0,
                name: CompactStr::new(stem),
                kind: NodeKind::ServiceClass,
                file_path: file_path.clone(),
                line_start: 1,
                line_end: line_count,
                package: package_name.clone(),
                repo_id,
                signature: Some(CompactStr::new(format!("module {}", stem))),
                docstring: None,
            });
        }

        // The settings file's routes sit on its first node: the file's identity at query time.
        if !nodes.is_empty() {
            for record in Self::task_route_records(&module, source_bytes) {
                relations.rpc_calls.push((0, record));
            }
        }
        relations.dependencies = Self::resolve_import_dependencies(content, &nodes, &imports);
        (nodes, relations)
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_node<'t>(
        node: Node<'t>,
        source: &[u8],
        file_path: &FilePath,
        repo_id: RepoId,
        package_name: &CompactStr,
        enclosing: Option<usize>,
        module: &Module<'t>,
        nodes: &mut Vec<ContractNode>,
        imports: &mut Vec<ImportRef>,
        producers: &mut Vec<(usize, CompactStr)>,
        consumers: &mut Vec<(usize, CompactStr)>,
        rpc_calls: &mut Vec<(usize, CompactStr)>,
        module_idx: &mut Option<usize>,
        brokers: &py_brokers::Scan,
        celery: &CeleryGate,
        django: &DjangoViews,
        signals: &py_signals::Signals,
        tags: &mut BrokerTags,
        connects: &mut Vec<(usize, usize)>,
        waiting: &mut Vec<CelerySite>,
        locals: &Scope,
        depth: usize,
    ) {
        if depth > crate::guard::AstGuard::MAX_NESTING_DEPTH {
            return;
        }

        let mut child_enclosing = enclosing;
        let function_locals;
        let mut child_locals = locals;

        match node.kind() {
            "import_statement" => {
                Self::collect_import_names(node, source, imports);
            }
            "import_from_statement" => {
                Self::collect_import_from(node, source, imports);
            }
            "class_definition" => {
                let class_name = node
                    .child_by_field_name("name")
                    .and_then(|n| n.utf8_text(source).ok())
                    .unwrap_or("UnknownClass");

                let first_line = node
                    .utf8_text(source)
                    .ok()
                    .and_then(|t| t.lines().next().map(|l| l.trim().to_string()))
                    .unwrap_or_else(|| format!("class {class_name}:"));

                let mut kind = NodeKind::ServiceClass;
                // `grpc_tools.protoc` always names its generated gRPC stub
                // module `<proto>_pb2_grpc.py`; it defines a `*Servicer` base
                // class for EVERY service in the shared .proto file, and every
                // service that imports it (to build its own handler
                // elsewhere) vendors an identical copy. Tagging the base class
                // itself as a declared GrpcService node here makes every
                // vendored copy look like a real implementation to
                // `analyze_grpc`'s server-handler search, even for services
                // that never subclass it. The real implementation (a
                // subclass, or the file that instantiates a server with it)
                // lives elsewhere and is picked up on its own merits.
                let is_generated_grpc_stub = file_path
                    .file_name()
                    .and_then(|f| f.to_str())
                    .is_some_and(|f| f.ends_with("_pb2_grpc.py"));
                if class_name.ends_with("Servicer") && !is_generated_grpc_stub {
                    kind = NodeKind::GrpcService;
                }

                let idx = nodes.len();
                nodes.push(ContractNode {
                    id: 0,
                    name: CompactStr::new(class_name),
                    kind,
                    file_path: file_path.clone(),
                    line_start: node.start_position().row + 1,
                    line_end: node.end_position().row + 1,
                    package: package_name.clone(),
                    repo_id,
                    signature: Some(CompactStr::new(first_line)),
                    docstring: None,
                });
                child_enclosing = Some(idx);
            }
            "function_definition" => {
                let func_name = node
                    .child_by_field_name("name")
                    .and_then(|n| n.utf8_text(source).ok())
                    .unwrap_or("unknown_func");

                let first_line = node
                    .utf8_text(source)
                    .ok()
                    .and_then(|t| t.lines().next().map(|l| l.trim().to_string()))
                    .unwrap_or_else(|| format!("def {func_name}():"));

                let mut kind = NodeKind::ServiceClass;
                let mut celery_task_name: Option<String> = None;
                let mut pending_task = None;
                let mut task_queue: Option<CompactStr> = None;
                let mut route: Option<(String, String)> = None;
                let mut decorators: Vec<Node> = Vec::new();
                // Check decorators (supporting multiple stacked decorators, e.g. @app.get + @login_required)
                let mut check_decorator = |dec_node: Node<'t>| {
                    decorators.push(dec_node);
                    if let Ok(dec_text) = dec_node.utf8_text(source) {
                        if celery.is_task_decorator(dec_node, source) {
                            kind = NodeKind::Queue;
                            celery_task_name = Self::celery_task_name_override(dec_node, source)
                                .or_else(|| Some(func_name.to_string()));
                            task_queue = Self::decorator_keyword_string(dec_node, source, "queue")
                                .and_then(usable_queue);
                        } else if let Some(app) = celery.pending_app(dec_node, source) {
                            let task = Self::celery_task_name_override(dec_node, source)
                                .unwrap_or_else(|| func_name.to_string());
                            pending_task = Some((app, task));
                            task_queue = Self::decorator_keyword_string(dec_node, source, "queue")
                                .and_then(usable_queue);
                        } else if (dec_text.contains("@app.")
                            || dec_text.contains("@router.")
                            || dec_text.contains("@api_router."))
                            // An `x.task` the gate refused is no route either.
                            && !Self::is_task_shaped(dec_text)
                        {
                            kind = NodeKind::HttpEndpoint;
                            if route.is_none() {
                                route = Self::extract_flask_route(dec_node, source);
                            }
                        }
                    }
                };

                if let Some(parent) = node.parent() {
                    if parent.kind() == "decorated_definition" {
                        for i in 0..parent.child_count() {
                            if let Some(child) = parent.child(i) {
                                if child.kind() == "decorator" {
                                    check_decorator(child);
                                }
                            }
                        }
                    }
                }
                // Fallback for sibling decorators
                let mut prev_opt = node.prev_sibling();
                while let Some(prev) = prev_opt {
                    if prev.kind() == "decorator" {
                        check_decorator(prev);
                    } else if prev.kind() != "comment" && prev.kind() != "\n" {
                        break;
                    }
                    prev_opt = prev.prev_sibling();
                }

                // A Django / DRF view entry (py_views): only a def no other rule claimed.
                let mut node_name = func_name.to_string();
                let mut view_sig = None;
                if kind == NodeKind::ServiceClass {
                    if let Some((name, verbs)) = django.entry(node, source, func_name, &decorators)
                    {
                        kind = NodeKind::HttpEndpoint;
                        view_sig = Some(format!(
                            "{}{verbs} {name}",
                            mesh_core::routes::DJANGO_VIEW_SIGNATURE
                        ));
                        node_name = name;
                    }
                }

                // `@receiver(sig, sender=M)`: a consumer of `sig` on this function. A decorator
                // met twice (the parent's children and the previous siblings) counts once.
                let mut receiver_sig: Vec<String> = Vec::new();
                if signals.django() {
                    let mut seen: Vec<usize> = Vec::new();
                    for dec in &decorators {
                        if seen.contains(&dec.start_byte()) {
                            continue;
                        }
                        seen.push(dec.start_byte());
                        for r in py_signals::receivers(*dec, source) {
                            tags.consumers.push((consumers.len(), Broker::InProc));
                            consumers.push((nodes.len(), CompactStr::new(&r.topic)));
                            // The signature is source text the credential gate does not rewrite:
                            // a credential-shaped signal name stays out of it (the topic is refused).
                            if !literal_is_credential(&r.topic) {
                                receiver_sig.push(match r.sender {
                                    Some(s) => format!("{} sender={s}", r.topic),
                                    None => r.topic,
                                });
                            }
                        }
                    }
                }
                let signal_sig = (!receiver_sig.is_empty())
                    .then(|| format!("django receiver {}: {first_line}", receiver_sig.join(", ")));
                let idx = nodes.len();
                if let Some(task_name) = celery_task_name {
                    if let Some(queue) = &task_queue {
                        rpc_calls.push((idx, queue_record(queue, &task_name)));
                    }
                    if let Some(record) = declared_name_record(func_name, &task_name) {
                        rpc_calls.push((idx, record));
                    }
                    consumers.push((idx, CompactStr::new(task_name)));
                } else if let Some((app, task)) = pending_task {
                    waiting.push(CelerySite {
                        producer: false,
                        module: CompactStr::new(app.module),
                        app: CompactStr::new(app.app),
                        node: idx as u32,
                        line: 0,
                        topic: CompactStr::new(task),
                        queue: task_queue,
                    });
                }

                // A route decorator's actual path/method (`@app.route('/users',
                // methods=['POST'])`, `@router.get("/health")`) used to be
                // discarded entirely — only the Python function name
                // (`create_user`) was kept, with no record anywhere of the
                // real HTTP contract it serves. Surfaced in `signature`
                // rather than replacing `name`, so existing symbol-name
                // lookups (`find_dependents`/`search_symbols`) are unaffected.
                let route_sig = route
                    .as_ref()
                    .map(|(method, path)| format!("{method} {path}"));

                nodes.push(ContractNode {
                    id: 0,
                    name: CompactStr::new(node_name),
                    kind,
                    file_path: file_path.clone(),
                    line_start: node.start_position().row + 1,
                    line_end: node.end_position().row + 1,
                    package: package_name.clone(),
                    repo_id,
                    signature: Some(CompactStr::new(
                        route_sig.or(view_sig).or(signal_sig).unwrap_or(first_line),
                    )),
                    docstring: None,
                });
                child_enclosing = Some(idx);
                function_locals = Self::function_locals(node, source, locals);
                child_locals = &function_locals;
            }
            "call" => {
                let idx = enclosing.unwrap_or(0);
                {
                    let claim = brokers.claim(node);
                    let (p0, c0, w0) = (producers.len(), consumers.len(), waiting.len());
                    // A call `py_brokers` reads (another broker) or knows is no producer (a
                    // class of this file) is not the shape-based Kafka reader's. With no node yet
                    // the call has none to attach to; a signal site does not need one.
                    if !nodes.is_empty()
                        && matches!(claim, None | Some(Claim::Broker(Broker::Kafka)))
                    {
                        Self::detect_event_call(
                            node,
                            source,
                            idx,
                            producers,
                            consumers,
                            module,
                            locals,
                            celery,
                            waiting,
                            brokers.brokered(),
                            claim.is_some(),
                        );
                    }
                    // A Django signal: `X.send(sender=..)` produces, `X.connect(h)` consumes.
                    let mut signal = false;
                    if claim.is_none() && producers.len() == p0 {
                        if let Some(topic) = py_signals::send_call(node, source, signals) {
                            signal = true;
                            tags.producers.push((producers.len(), Broker::InProc));
                            producers.push((idx, CompactStr::new(topic)));
                        } else if let Some(connect) =
                            py_signals::connect_call(node, source, signals)
                        {
                            tags.consumers.push((consumers.len(), Broker::InProc));
                            connects.push((consumers.len(), connect.line));
                            consumers.push((idx, CompactStr::new(connect.topic)));
                        }
                    }
                    if let Some((line, queue)) = Self::method_token(node, source) {
                        let queue_name = if queue {
                            send_queue(node, source)
                        } else {
                            None
                        };
                        tags.sites
                            .extend((p0..producers.len()).map(|producer| CallSite {
                                producer,
                                line,
                                queue,
                                signal,
                                queue_name: queue_name.clone(),
                            }));
                        // A producer waiting on an imported app gets its node when it links.
                        for site in waiting[w0..].iter_mut().filter(|s| s.producer) {
                            site.line = line as u32;
                            site.queue = queue_name.clone();
                        }
                    }
                    if let Some(Claim::Broker(b)) = claim {
                        tags.producers.extend((p0..producers.len()).map(|i| (i, b)));
                        tags.consumers.extend((c0..consumers.len()).map(|i| (i, b)));
                    }
                }
                // Deliberately NOT gated by `!nodes.is_empty()` like the event
                // detection above: a gRPC client is very often wired up at
                // module scope with no prior def/class in the file at all
                // (a minimal script that just imports grpc, opens a channel,
                // and builds a stub) — gating on `nodes` being non-empty
                // would silently drop that shape, defeating the whole point
                // of `module_node_idx` lazily creating one on demand. A
                // real-world example with at least one prior declaration:
                // Online Boutique's recommendationservice builds its
                // ProductCatalogService stub directly inside
                // `if __name__ == "__main__":`, not inside any function.
                // Node 0 (whatever ContractNode happened to be declared
                // first) would be a wrong, arbitrary attribution there.
                let rpc_idx = enclosing.unwrap_or_else(|| {
                    Self::module_node_idx(nodes, file_path, package_name, repo_id, module_idx)
                });
                Self::detect_grpc_stub_call(node, source, rpc_idx, rpc_calls);
            }
            _ => {}
        }

        let mut cursor = node.walk();
        for child in node.children(&mut cursor) {
            Self::visit_node(
                child,
                source,
                file_path,
                repo_id,
                package_name,
                child_enclosing,
                module,
                nodes,
                imports,
                producers,
                consumers,
                rpc_calls,
                module_idx,
                brokers,
                celery,
                django,
                signals,
                tags,
                connects,
                waiting,
                child_locals,
                depth + 1,
            );
        }
    }

    /// Returns the index of a synthetic module-level `ContractNode`,
    /// creating it (named after the file's stem, e.g. `recommendation_server`
    /// for `recommendation_server.py`) the first time it's actually needed —
    /// most Python files never call this, since most calls happen inside a
    /// function or class the normal walk already attributes them to.
    fn module_node_idx(
        nodes: &mut Vec<ContractNode>,
        file_path: &FilePath,
        package_name: &CompactStr,
        repo_id: RepoId,
        module_idx: &mut Option<usize>,
    ) -> usize {
        if let Some(idx) = *module_idx {
            return idx;
        }
        let stem = file_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("module");
        let idx = nodes.len();
        nodes.push(ContractNode {
            id: 0,
            name: CompactStr::new(stem),
            kind: NodeKind::ServiceClass,
            file_path: file_path.clone(),
            line_start: 1,
            line_end: 1,
            package: package_name.clone(),
            repo_id,
            signature: Some(CompactStr::new(format!("module {stem}"))),
            docstring: None,
        });
        *module_idx = Some(idx);
        idx
    }

    /// `grpc_tools.protoc` always names a service's generated client stub
    /// class `<Service>Stub`, in a module itself named `<proto>_pb2_grpc.py`
    /// — constructed at the real call site as
    /// `<proto>_pb2_grpc.<Service>Stub(channel)`, e.g.
    /// `demo_pb2_grpc.ProductCatalogServiceStub(channel)`. Only that
    /// qualified-attribute shape counts: a bare `<Service>Stub(...)` call
    /// with no `_pb2_grpc`-module qualifier is not accepted, because nothing
    /// then distinguishes a real generated stub from a hand-written test
    /// double or mock also named `<Something>Stub` — a common Python testing
    /// idiom that would otherwise fabricate an RPC-call edge to a real
    /// service of the same name.
    fn detect_grpc_stub_call(
        node: Node,
        source: &[u8],
        idx: usize,
        rpc_calls: &mut Vec<(usize, CompactStr)>,
    ) {
        let Some(func) = node.child_by_field_name("function") else {
            return;
        };
        if func.kind() != "attribute" {
            return;
        }
        let Some(module_obj) = func.child_by_field_name("object") else {
            return;
        };
        let Ok(module_text) = module_obj.utf8_text(source) else {
            return;
        };
        if !module_text.ends_with("_pb2_grpc") {
            return;
        }
        let Some(attr) = func.child_by_field_name("attribute") else {
            return;
        };
        let Ok(name) = attr.utf8_text(source) else {
            return;
        };
        let Some(service) = name.strip_suffix("Stub") else {
            return;
        };
        if service.is_empty() {
            return;
        }
        rpc_calls.push((idx, CompactStr::new(service)));
    }

    // Import extraction

    fn collect_import_names(node: Node, source: &[u8], imports: &mut Vec<ImportRef>) {
        let mut cursor = node.walk();
        for name in node.children_by_field_name("name", &mut cursor) {
            Self::push_name_ref(name, source, true, imports);
        }
    }

    fn collect_import_from(node: Node, source: &[u8], imports: &mut Vec<ImportRef>) {
        if let Some(module) = node.child_by_field_name("module_name") {
            match module.kind() {
                "relative_import" => {
                    if let Ok(text) = module.utf8_text(source) {
                        imports.push(ImportRef {
                            target: text.to_string(),
                            search_text: text.to_string(),
                            module_like: true,
                        });
                    }
                }
                "dotted_name" => {
                    if let Ok(text) = module.utf8_text(source) {
                        imports.push(ImportRef {
                            target: text.to_string(),
                            search_text: text.to_string(),
                            module_like: true,
                        });
                    }
                }
                _ => {}
            }
        }

        let mut cursor = node.walk();
        for name in node.children_by_field_name("name", &mut cursor) {
            Self::push_name_ref(name, source, false, imports);
        }
    }

    fn push_name_ref(name: Node, source: &[u8], module_like: bool, imports: &mut Vec<ImportRef>) {
        match name.kind() {
            "dotted_name" => {
                if let Ok(text) = name.utf8_text(source) {
                    imports.push(ImportRef {
                        target: text.to_string(),
                        search_text: text.to_string(),
                        module_like,
                    });
                }
            }
            "aliased_import" => {
                let orig = name
                    .child_by_field_name("name")
                    .and_then(|n| n.utf8_text(source).ok());
                let alias = name
                    .child_by_field_name("alias")
                    .and_then(|n| n.utf8_text(source).ok());
                if let Some(orig) = orig {
                    imports.push(ImportRef {
                        target: orig.to_string(),
                        search_text: alias.unwrap_or(orig).to_string(),
                        module_like,
                    });
                }
            }
            _ => {}
        }
    }

    fn resolve_import_dependencies(
        content: &str,
        nodes: &[ContractNode],
        imports: &[ImportRef],
    ) -> Vec<(usize, CompactStr)> {
        let mut deps = Vec::new();
        if imports.is_empty() || nodes.is_empty() {
            return deps;
        }

        let content_lines: Vec<&str> = content.lines().collect();
        let mut seen: HashSet<(usize, String)> = HashSet::new();

        for (i, node) in nodes.iter().enumerate() {
            let body = content_lines
                .get(node.line_start.saturating_sub(1)..node.line_end)
                .unwrap_or(&[]);

            for imp in imports {
                if imp.target.is_empty() {
                    continue;
                }
                let is_used =
                    imp.module_like || body.iter().any(|l| l.contains(imp.search_text.as_str()));
                if is_used && seen.insert((i, imp.target.clone())) {
                    deps.push((i, CompactStr::new(imp.target.as_str())));
                }
            }
        }

        deps
    }

    // Native event producer/consumer detection

    /// The 1-based row of the method token of a `recv.method(...)` call, and whether the method
    /// is a Celery `delay` / `apply_async` / `s` / `si` / `signature`.
    fn method_token(call: Node, source: &[u8]) -> Option<(usize, bool)> {
        let method = call
            .child_by_field_name("function")
            .filter(|f| f.kind() == "attribute")?
            .child_by_field_name("attribute")?;
        let queue = matches!(
            method.utf8_text(source).ok()?,
            "delay" | "apply_async" | "s" | "si" | "signature"
        );
        Some((method.start_position().row + 1, queue))
    }

    /// Is this call the receiver of a `.delay(..)` / `.apply_async(..)` call, which then owns the site?
    fn is_sent_here(call: Node, source: &[u8]) -> bool {
        // `x.s(..).set(..).apply_async()`: `set` hands the signature on (9.0 T105b).
        let mut cur = call;
        loop {
            let Some(attr) = cur
                .parent()
                .filter(|p| p.kind() == "attribute")
                .filter(|p| p.child_by_field_name("object").map(|o| o.id()) == Some(cur.id()))
            else {
                return false;
            };
            let Some(grand) = attr.parent().filter(|g| g.kind() == "call") else {
                return false;
            };
            match attr
                .child_by_field_name("attribute")
                .and_then(|a| a.utf8_text(source).ok())
            {
                Some("delay" | "apply_async") => return true,
                Some("set") => cur = grand,
                _ => return false,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn detect_event_call<'t>(
        node: Node<'t>,
        source: &[u8],
        enclosing: usize,
        producers: &mut Vec<(usize, CompactStr)>,
        consumers: &mut Vec<(usize, CompactStr)>,
        module: &Module<'t>,
        locals: &Scope,
        celery: &CeleryGate,
        waiting: &mut Vec<CelerySite>,
        brokered: bool,
        claimed: bool,
    ) {
        let Some(func) = node.child_by_field_name("function") else {
            return;
        };
        let Some(args) = node.child_by_field_name("arguments") else {
            return;
        };
        let ctx = |literals| Ctx {
            module,
            scope: locals,
            literals,
        };

        match func.kind() {
            "attribute" => {
                let Some(method_node) = func.child_by_field_name("attribute") else {
                    return;
                };
                let Ok(method) = method_node.utf8_text(source) else {
                    return;
                };

                match method {
                    "delay" | "apply_async" | "s" | "si" | "signature" => {
                        // A signature (`x.s(..)`, `x.si(..)`, `x.signature(..)`) is a producer of
                        // its own wherever it sits (chain, group, `|`, `link=`, a return). The
                        // `x.s(..).delay()` shape is the `delay` call's one site, and a wrapper
                        // on a wrapper is read at its innermost one.
                        let signature = matches!(method, "s" | "si" | "signature");
                        match func
                            .child_by_field_name("object")
                            .filter(|o| {
                                !signature
                                    || (o.kind() != "call"
                                        && !Self::is_sent_here(node, source)
                                        && !(method == "signature"
                                            && celery.signature_by_name(node, source)))
                            })
                            .and_then(|o| celery.producer_task(o, source))
                        {
                            Some((task, None)) => {
                                producers.push((enclosing, CompactStr::new(task)));
                            }
                            Some((task, Some(app))) => waiting.push(CelerySite {
                                producer: true,
                                module: CompactStr::new(&app.module),
                                app: CompactStr::new(&app.app),
                                node: enclosing as u32,
                                line: 0,
                                topic: CompactStr::new(task),
                                queue: None,
                            }),
                            None => {}
                        }
                    }
                    "produce" | "send" | "send_and_wait" | "publish" => {
                        // `send` / `publish` are everyday method names: without a broker
                        // import, or with an `@` (an email address), the string is no topic. A
                        // credential-shaped literal always passes, so the refusal counts it.
                        let generic = matches!(method, "send" | "publish");
                        // A local string is read as the topic where one is named (a claimed broker
                        // client, or only keywords: `topic=`). With a second argument or any
                        // keyword next to a positional one the first may be the payload
                        // (`q.send(value, key)`), so only a topic-named local counts; with
                        // one positional on an unclaimed receiver `ws.send(msg)` sends `msg`.
                        let (mut positional, mut keywords) = (0, 0);
                        let mut cursor = args.walk();
                        for a in args.named_children(&mut cursor) {
                            match a.kind() {
                                "comment" => {}
                                "keyword_argument" => keywords += 1,
                                _ => positional += 1,
                            }
                        }
                        let gate = if claimed || positional == 0 {
                            Gate::Always
                        } else if positional >= 2 || keywords > 0 {
                            Gate::TopicNamed
                        } else {
                            Gate::Never
                        };
                        if let Some(topic) = Self::first_arg_value(args, source, "topic", ctx(gate))
                            .filter(|t| {
                                !generic
                                    || literal_is_credential(t)
                                    || (brokered && !t.contains('@'))
                            })
                        {
                            producers.push((enclosing, CompactStr::new(topic)));
                        }
                    }
                    "subscribe" => {
                        for topic in Self::list_or_scalar_values(args, source, ctx(Gate::Always)) {
                            consumers.push((enclosing, CompactStr::new(topic)));
                        }
                    }
                    _ => {}
                }
            }
            "identifier" => {
                if let Ok(name) = func.utf8_text(source) {
                    if name == "AIOKafkaConsumer" {
                        for topic in Self::positional_string_values(args, source, ctx(Gate::Always))
                        {
                            consumers.push((enclosing, CompactStr::new(topic)));
                        }
                    }
                }
            }
            _ => {}
        }
    }

    /// Extracts `(METHOD, path)` from an `@app.route(...)` / `@router.get(...)`
    /// / `@api_router.post(...)`-style decorator's own call expression.
    /// Flask's `@app.route(path, methods=[...])` gets its method from the
    /// `methods` keyword argument (defaulting to `"GET"`, Flask's own
    /// default when it's omitted); FastAPI/typical `APIRouter`-style
    /// `@router.<verb>(path)` gets it directly from the attribute name
    /// (`get`, `post`, ...) instead — a real, different shape from the same
    /// `@app.`/`@router.` prefix this file's caller already gates on.
    fn extract_flask_route(dec_node: Node, source: &[u8]) -> Option<(String, String)> {
        let call = dec_node.named_child(0).filter(|c| c.kind() == "call")?;
        let func = call.child_by_field_name("function")?;
        if func.kind() != "attribute" {
            return None;
        }
        let verb = func
            .child_by_field_name("attribute")
            .and_then(|a| a.utf8_text(source).ok())?;

        let args = call.child_by_field_name("arguments")?;
        let mut positional_path = None;
        let mut rule_kwarg_path = None;
        let mut methods_kwarg: Vec<String> = Vec::new();
        let mut cursor = args.walk();
        for arg in args.named_children(&mut cursor) {
            match arg.kind() {
                "string" if positional_path.is_none() => {
                    positional_path = Self::string_literal_value(arg, source);
                }
                "keyword_argument" => {
                    let kwarg_name = arg
                        .child_by_field_name("name")
                        .and_then(|n| n.utf8_text(source).ok());
                    match kwarg_name {
                        // Flask's `@app.route(rule='/x')` — `rule` is a
                        // legitimate named parameter, not just positional.
                        Some("rule") => {
                            rule_kwarg_path = arg
                                .child_by_field_name("value")
                                .and_then(|v| Self::string_literal_value(v, source));
                        }
                        Some("methods") => {
                            if let Some(list) = arg.child_by_field_name("value") {
                                if matches!(list.kind(), "list" | "tuple") {
                                    let mut list_cursor = list.walk();
                                    methods_kwarg = list
                                        .named_children(&mut list_cursor)
                                        .filter_map(|s| Self::string_literal_value(s, source))
                                        .collect();
                                }
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        let path = positional_path.or(rule_kwarg_path)?;

        let method = if verb.eq_ignore_ascii_case("route") {
            if methods_kwarg.is_empty() {
                "GET".to_string()
            } else {
                // Every declared method, not just the first — a route
                // registered for `methods=['GET', 'POST']` really does
                // accept both; silently keeping only "GET" would misreport
                // its actual HTTP contract.
                methods_kwarg.join(",")
            }
        } else if matches!(
            verb.to_ascii_lowercase().as_str(),
            "get" | "post" | "put" | "delete" | "patch" | "head" | "options"
        ) {
            verb.to_string()
        } else {
            return None;
        };
        Some((method.to_ascii_uppercase(), path))
    }

    /// `@x.task` / `@x.shared_task`, called or not: the shape of a task decorator, whoever owns it.
    fn is_task_shaped(dec_text: &str) -> bool {
        let head = dec_text.split('(').next().unwrap_or(dec_text);
        head.ends_with(".task") || head.ends_with(".shared_task")
    }

    /// The explicit task name of a decorator: the value of its `name=` KEYWORD argument when that
    /// is a plain string literal. `queue_name="q"`, a positional string or a `name` inside another
    /// argument's value are not it.
    fn celery_task_name_override(dec_node: Node, source: &[u8]) -> Option<String> {
        Self::decorator_keyword_string(dec_node, source, "name")
    }

    /// The value of the `key=` KEYWORD argument of a decorator call when it is a plain string
    /// literal (9.0 T105b: also the `queue=` of a task decorator).
    fn decorator_keyword_string(dec_node: Node, source: &[u8], key: &str) -> Option<String> {
        let mut dc = dec_node.walk();
        let call = dec_node
            .named_children(&mut dc)
            .find(|c| c.kind() == "call")?;
        Self::keyword_literal(call.child_by_field_name("arguments")?, source, key)
    }

    /// The plain string literal a `key=` keyword argument of `args` holds.
    fn keyword_literal(args: Node, source: &[u8], key: &str) -> Option<String> {
        let mut cursor = args.walk();
        let value = args.named_children(&mut cursor).find_map(|arg| {
            let name = arg.child_by_field_name("name")?;
            (arg.kind() == "keyword_argument" && name.utf8_text(source) == Ok(key))
                .then(|| arg.child_by_field_name("value"))
                .flatten()
        })?;
        Self::quoted_literal(value, source)
    }

    /// The text of a quoted string literal node (no prefix, no f-string, not empty or triple-quoted).
    fn quoted_literal(value: Node, source: &[u8]) -> Option<String> {
        if value.kind() != "string" {
            return None;
        }
        let text = value.utf8_text(source).ok()?;
        let quote = text.chars().next().filter(|q| matches!(q, '\'' | '"'))?;
        let inner = text.strip_prefix(quote)?.strip_suffix(quote)?;
        // `""` and a triple-quoted string leave a quote at the start: not a plain name.
        (!inner.is_empty() && !inner.starts_with(quote)).then(|| inner.to_string())
    }

    /// The `&<queue>~<pattern>` records of a literal Celery `task_routes` dict (9.0 T105b-2): a
    /// module-level `task_routes` / `CELERY_TASK_ROUTES` / `CELERY_ROUTES` (or `<x>.conf.<name>`)
    /// assigned a dict literal, each entry `"pattern": {"queue": "q", ..}`. An entry of another
    /// shape (a `re.compile` key, a value with no literal `queue`, a spread), a credential-shaped
    /// queue or pattern, or a pattern that is no dotted name with `*` gives no record. Entries stay
    /// in source order: the first matching key wins in Celery.
    fn task_route_records(module: &Module, source: &[u8]) -> Vec<CompactStr> {
        // Celery reads one setting: the LAST assignment of the file wins, it is no merge. When it
        // is no dict literal nothing is known.
        let last = module
            .iter()
            .filter(|(t, _)| {
                t.rsplit('.')
                    .next()
                    .is_some_and(|name| TASK_ROUTES_NAMES.contains(&name))
            })
            .flat_map(|(_, values)| values)
            .max_by_key(|v| v.start_byte());
        let mut out = Vec::new();
        if let Some(dict) = last.filter(|r| r.kind() == "dictionary") {
            let mut cursor = dict.walk();
            for pair in dict
                .named_children(&mut cursor)
                .filter(|p| p.kind() == "pair")
            {
                let (Some(key), Some(value)) = (
                    pair.child_by_field_name("key"),
                    pair.child_by_field_name("value"),
                ) else {
                    continue;
                };
                let Some(pattern) = Self::quoted_literal(key, source).filter(|p| {
                    p.chars()
                        .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '*'))
                        && !literal_is_credential(p)
                }) else {
                    continue;
                };
                let queue = (value.kind() == "dictionary")
                    .then(|| Self::dict_literal(value, source, "queue"))
                    .flatten()
                    .and_then(usable_queue);
                if let Some(queue) = queue {
                    out.push(CompactStr::new(format!(
                        "{}{queue}~{pattern}",
                        mesh_core::CELERY_QUEUE_PREFIX
                    )));
                }
            }
        }
        out
    }

    /// The quoted string literal of the `"key": ".."` pair of a dict literal.
    fn dict_literal(dict: Node, source: &[u8], key: &str) -> Option<String> {
        let mut cursor = dict.walk();
        let value = dict.named_children(&mut cursor).find_map(|pair| {
            let k = pair.child_by_field_name("key")?;
            (pair.kind() == "pair" && Self::quoted_literal(k, source).as_deref() == Some(key))
                .then(|| pair.child_by_field_name("value"))
                .flatten()
        })?;
        Self::quoted_literal(value, source)
    }

    fn first_arg_value(args: Node, source: &[u8], kw_name: &str, ctx: Ctx) -> Option<String> {
        let mut cursor = args.walk();
        let mut kw_val: Option<String> = None;
        for child in args.children(&mut cursor) {
            if !child.is_named() || child.kind() == "comment" {
                continue;
            }
            if child.kind() == "keyword_argument" {
                if kw_val.is_none() {
                    let matches_name = child
                        .child_by_field_name("name")
                        .and_then(|n| n.utf8_text(source).ok())
                        == Some(kw_name);
                    if matches_name {
                        if let Some(value) = child.child_by_field_name("value") {
                            kw_val = Self::resolve_expr_to_string(value, source, ctx);
                        }
                    }
                }
                continue;
            }
            return Self::resolve_expr_to_string(child, source, ctx);
        }
        kw_val
    }

    fn positional_string_values(args: Node, source: &[u8], ctx: Ctx) -> Vec<String> {
        let mut out = Vec::new();
        let mut cursor = args.walk();
        for child in args.children(&mut cursor) {
            if !child.is_named() || child.kind() == "comment" {
                continue;
            }
            if child.kind() == "keyword_argument" {
                break;
            }
            if let Some(val) = Self::resolve_expr_to_string(child, source, ctx) {
                out.push(val);
            }
        }
        out
    }

    fn list_or_scalar_values<'t>(args: Node<'t>, source: &[u8], ctx: Ctx<'_, 't>) -> Vec<String> {
        let mut cursor = args.walk();
        let Some(mut first) = args
            .children(&mut cursor)
            .find(|c| c.is_named() && c.kind() != "comment")
        else {
            return Vec::new();
        };
        // `subscribe(TOPICS)` with `TOPICS = [...]` at module level.
        if first.kind() == "identifier" {
            let name = first.utf8_text(source).unwrap_or_default();
            if let Some(list) = Some(name)
                .filter(|n| ctx.scope.get(n).is_none())
                .and_then(|n| {
                    ctx.assigned(n)
                        .iter()
                        .find(|r| matches!(r.kind(), "list" | "tuple"))
                })
            {
                first = *list;
            }
        }

        if first.kind() == "list" || first.kind() == "tuple" {
            let mut inner_cursor = first.walk();
            first
                .children(&mut inner_cursor)
                .filter(|c| c.is_named())
                .filter_map(|c| Self::resolve_expr_to_string(c, source, ctx))
                .collect()
        } else {
            Self::resolve_expr_to_string(first, source, ctx)
                .into_iter()
                .collect()
        }
    }

    /// `os.environ["KEY"]`, `os.environ.get("KEY"[, "def"])`, `os.getenv("KEY"[, "def"])`
    /// as the `${KEY}` placeholder the configuration files resolve; anything else is not a
    /// config read.
    pub(super) fn config_value(node: Node, source: &[u8]) -> Option<String> {
        let string_arg =
            |n: Node| (n.kind() == "string").then(|| Self::string_literal_value(n, source))?;
        match node.kind() {
            "subscript" => {
                let object = node.child_by_field_name("value")?.utf8_text(source).ok()?;
                if !matches!(object, "os.environ" | "environ") {
                    return None;
                }
                let key = string_arg(node.child_by_field_name("subscript")?)?;
                crate::config_ref::placeholder(&key, None)
            }
            "call" => {
                let func = node
                    .child_by_field_name("function")?
                    .utf8_text(source)
                    .ok()?;
                if !matches!(
                    func,
                    "os.getenv" | "os.environ.get" | "environ.get" | "getenv"
                ) {
                    return None;
                }
                let args = node.child_by_field_name("arguments")?;
                let mut cursor = args.walk();
                let mut positional = args.named_children(&mut cursor);
                let key = string_arg(positional.next()?)?;
                let default = match positional.next() {
                    None => None,
                    Some(d) => Some(string_arg(d)?),
                };
                crate::config_ref::placeholder(&key, default.as_deref())
            }
            _ => None,
        }
    }

    fn resolve_expr_to_string(node: Node, source: &[u8], ctx: Ctx) -> Option<String> {
        if node.kind() == "string" {
            return Self::string_literal_value(node, source);
        }
        if let Some(reference) =
            Self::config_value(node, source).or_else(|| Self::ini_value(node, source, ctx))
        {
            return Some(reference);
        }
        if node.kind() == "identifier" || node.kind() == "attribute" {
            let var_name = node.utf8_text(source).ok()?.trim();
            // A name the function binds is that binding or nothing, never the module's value.
            if let Some(local) = ctx.local(var_name) {
                return local;
            }
            if let Some(val) = Self::find_assignment_in_root(ctx.module, source, var_name) {
                return Some(val);
            }
        }
        None
    }

    /// The module-level assignments, by target text (see [`Module`]).
    fn module_assignments<'t>(root: Node<'t>, source: &[u8]) -> Module<'t> {
        let mut out: Module = HashMap::new();
        let mut cursor = root.walk();
        for child in root.children(&mut cursor) {
            let assign = match child.kind() {
                "expression_statement" => child.child(0).filter(|a| a.kind() == "assignment"),
                "assignment" => Some(child),
                _ => None,
            };
            let (Some(left), Some(right)) = (
                assign.and_then(|a| a.child_by_field_name("left")),
                assign.and_then(|a| a.child_by_field_name("right")),
            ) else {
                continue;
            };
            if let Ok(target) = left.utf8_text(source) {
                out.entry(target.trim().to_string())
                    .or_default()
                    .push(right);
            }
        }
        out
    }

    fn find_assignment_in_root(
        module: &Module,
        source: &[u8],
        target_name: &str,
    ) -> Option<String> {
        let ctx = Ctx {
            module,
            scope: &Scope {
                names: HashMap::new(),
                parent: None,
            },
            literals: Gate::Always,
        };
        ctx.assigned(target_name).iter().find_map(|right| {
            if right.kind() == "string" {
                // A credential-named constant is no topic (`API_TOKEN = '...'`) unless its name
                // says topic and its value is a name (`PASSWORD_RESET_TOPIC = 'password-reset'`).
                let value = Self::string_literal_value(*right, source)?;
                return Self::constant_name_ok(target_name, &value, false).then_some(value);
            }
            Self::config_value(*right, source).or_else(|| Self::ini_value(*right, source, ctx))
        })
    }

    /// `CFG["section"]["key"]` where `CFG` is a module-level name assigned only from calls of a
    /// configuration loader (a callee named like `get_system_config`, `load_conf`, `read_settings`,
    /// `ConfigParser`: the shape of a `configparser` mapping), as the `${section.key}` placeholder
    /// the INI files resolve. A dict literal, a data constructor (`dict`, `json.loads`,
    /// `defaultdict`), a parameter or an import is no config object: nothing is read. The option
    /// name is lowercased as `configparser` does.
    fn ini_value(node: Node, source: &[u8], ctx: Ctx) -> Option<String> {
        let string_key =
            |n: Node| (n.kind() == "string").then(|| Self::string_literal_value(n, source))?;
        if node.kind() != "subscript" {
            return None;
        }
        let key = string_key(node.child_by_field_name("subscript")?)?;
        let inner = node.child_by_field_name("value")?;
        if inner.kind() != "subscript" {
            return None;
        }
        let section = string_key(inner.child_by_field_name("subscript")?)?;
        let object = inner.child_by_field_name("value")?;
        if object.kind() != "identifier" {
            return None;
        }
        let object_name = object.utf8_text(source).ok()?;
        if ctx.scope.get(object_name).is_some() {
            return None;
        }
        let assigned = ctx.assigned(object_name);
        let loader = |r: &Node| {
            let callee = r.child_by_field_name("function")?.utf8_text(source).ok()?;
            Self::is_config_loader(callee.rsplit('.').next()?).then_some(())
        };
        if assigned.is_empty()
            || assigned
                .iter()
                .any(|r| r.kind() != "call" || loader(r).is_none())
        {
            return None;
        }
        crate::config_ref::placeholder(&format!("{section}.{}", key.to_ascii_lowercase()), None)
    }

    /// Whether a callee name is a configuration loader: one of its words (split on `_` and on
    /// camelCase) is `conf`, `cfg`, `settings`, `dynaconf` or starts with `config`. A substring
    /// would take `find_conflicts` or `confirm`.
    fn is_config_loader(name: &str) -> bool {
        let mut words: Vec<String> = Vec::new();
        let mut prev_lower = false;
        for c in name.chars() {
            if c == '_' || (c.is_ascii_uppercase() && prev_lower) || words.is_empty() {
                words.push(String::new());
            }
            if c != '_' {
                if let Some(w) = words.last_mut() {
                    w.push(c.to_ascii_lowercase());
                }
            }
            prev_lower = c.is_ascii_lowercase() || c.is_ascii_digit();
        }
        words.iter().any(|w| {
            matches!(w.as_str(), "conf" | "cfg" | "settings" | "dynaconf")
                || w.starts_with("config")
        })
    }

    /// The names `func` binds itself, one walk of its body, chained to `parent`'s. Nested
    /// functions, classes and lambdas are other scopes: a function gets its own walk when visited.
    /// A name bound once by `NAME = "literal"` (a plain name-shaped string, `NAME` not
    /// credential-named) keeps that literal; any other binding, or a second one, leaves it
    /// unresolved: better no topic than the module's value. `global NAME` read-only leaves the
    /// module's name visible; `nonlocal NAME` the enclosing function's.
    fn function_locals<'a>(func: Node, source: &[u8], parent: &'a Scope<'a>) -> Scope<'a> {
        let mut names: HashMap<String, Local> = HashMap::new();
        let mut shared: Vec<(String, bool)> = Vec::new();
        let mut bind = |name: &str, literal: Option<&str>| {
            let local = literal
                .filter(|v| !names.contains_key(name) && Self::local_literal_ok(name, v))
                .map_or(Local::Unresolved, |v| Local::Literal(v.to_string()));
            names.insert(name.to_string(), local);
        };
        if let Some(params) = func.child_by_field_name("parameters") {
            bind_locals(params, source, &mut |n| bind(n, None));
        }
        let mut stack: Vec<Node> = func.child_by_field_name("body").into_iter().collect();
        while let Some(n) = stack.pop() {
            match n.kind() {
                "function_definition" | "class_definition" => {
                    if let Some(name) = n.child_by_field_name("name") {
                        bind(name.utf8_text(source).unwrap_or_default(), None);
                    }
                    continue;
                }
                "lambda" => {
                    // Its parameters shadow only inside it; binding them here is the safe side.
                    if let Some(params) = n.child_by_field_name("parameters") {
                        bind_locals(params, source, &mut |n| bind(n, None));
                    }
                    continue;
                }
                "global_statement" | "nonlocal_statement" => {
                    let module = n.kind() == "global_statement";
                    let mut cursor = n.walk();
                    for id in n.named_children(&mut cursor) {
                        if let Ok(name) = id.utf8_text(source) {
                            shared.push((name.to_string(), module));
                        }
                    }
                }
                _ => {
                    let literal = (n.kind() == "assignment")
                        .then(|| {
                            n.child_by_field_name("left")
                                .zip(n.child_by_field_name("right"))
                        })
                        .flatten()
                        .filter(|(l, r)| l.kind() == "identifier" && r.kind() == "string")
                        .and_then(|(_, r)| Self::plain_string(r, source));
                    bind_locals(n, source, &mut |name| bind(name, literal.as_deref()));
                }
            }
            let mut cursor = n.walk();
            stack.extend(n.named_children(&mut cursor));
        }
        // A shared name this function assigns is no literal we can trust; one it only reads is
        // the module's (`global`) or the enclosing function's (`nonlocal`) own.
        for (name, module) in shared {
            if let Some(bound) = names.get_mut(&name) {
                *bound = Local::Unresolved;
            } else if module {
                names.insert(name, Local::Module);
            }
        }
        Scope {
            names,
            parent: Some(parent),
        }
    }

    /// A string with no interpolation (`f"loc-{n}"` is a name built at run time).
    fn plain_string(node: Node, source: &[u8]) -> Option<String> {
        let mut cursor = node.walk();
        let interpolated = node
            .children(&mut cursor)
            .any(|c| c.kind() == "interpolation");
        (!interpolated)
            .then(|| Self::string_literal_value(node, source))
            .flatten()
    }

    /// Whether a local's string may name a topic: a single name-shaped token (no whitespace, so
    /// not a message or a statement) that is no credential, bound to a name no credential has.
    fn local_literal_ok(name: &str, value: &str) -> bool {
        Self::constant_name_ok(name, value, true)
    }

    /// Whether a constant or a local named `name` may hold the topic `value`. A name with no
    /// credential word always may (a module constant as written, a local if the value is a name);
    /// one with a credential word (`PASSWORD_RESET_TOPIC`, `KEY_EVENTS`, `ROUTING_KEY`) only when
    /// it ends in a topic word and the value is a name the secret-value gate accepts with no
    /// token-long (20+) segment.
    fn constant_name_ok(name: &str, value: &str, value_must_be_name: bool) -> bool {
        let credential = member_is_credential_named(name);
        let topic_suffix = ends_in_word(
            name,
            &[
                "topic",
                "topics",
                "subject",
                "subjects",
                "queue",
                "queues",
                "channel",
                "channels",
                "stream",
                "streams",
                "events",
                "routing_key",
            ],
        );
        if credential
            && (!topic_suffix
                || literal_is_credential(value)
                // A letters-only random value passes the name gate: no segment may be token-long.
                || value
                    .split(['.', '-', '_', ':', '/'])
                    .any(|seg| seg.len() >= 20))
        {
            return false;
        }
        (!credential && !value_must_be_name) || constant_is_a_name("", value)
    }

    fn string_literal_value(node: Node, source: &[u8]) -> Option<String> {
        let text = node.utf8_text(source).ok()?.trim();
        let quote_pos = text.find(['\'', '"'])?;
        let quote = text.as_bytes()[quote_pos] as char;
        let after = &text[quote_pos + quote.len_utf8()..];
        let end = after.rfind(quote)?;
        // `"""text"""`: the delimiter is three quotes, not one.
        let triple = [quote; 3].iter().collect::<String>();
        if let Some(inner) = text[quote_pos..]
            .strip_prefix(&triple)
            .and_then(|r| r.strip_suffix(&triple))
        {
            return Some(inner.to_string());
        }
        Some(after[..end].to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_core::{ContractGraph, NodeId};

    fn make_parser() -> Parser {
        let mut parser = Parser::new();
        let lang = tree_sitter_python::LANGUAGE.into();
        parser.set_language(&lang).expect("load python grammar");
        parser
    }

    #[test]
    fn test_python_extractor() {
        let code = r#"
class UserServicer:
    def GetUser(self, request, context):
        pass

@app.get("/users")
def list_users():
    return []
"#;
        let mut parser = make_parser();

        let nodes = PythonExtractor::extract(Path::new("services/user.py"), code, 3, &mut parser);
        assert!(nodes
            .iter()
            .any(|n| n.name == "UserServicer" && n.kind == NodeKind::GrpcService));
        assert!(nodes.iter().any(|n| n.name == "GetUser"));
        assert!(nodes
            .iter()
            .any(|n| n.name == "list_users" && n.kind == NodeKind::HttpEndpoint));
    }

    /// A `*Servicer` class defined inside a `grpc_tools.protoc`-generated
    /// `*_pb2_grpc.py` stub is a base class and must NOT be tagged `GrpcService`.
    #[test]
    fn generated_pb2_grpc_servicer_base_class_is_not_tagged_grpc_service() {
        let code = r#"
class CheckoutServiceServicer(object):
    """Missing associated documentation comment in .proto file."""

    def PlaceOrder(self, request, context):
        raise NotImplementedError()
"#;
        let mut parser = make_parser();
        let nodes = PythonExtractor::extract(
            Path::new("src/emailservice/demo_pb2_grpc.py"),
            code,
            3,
            &mut parser,
        );
        let servicer = nodes
            .iter()
            .find(|n| n.name == "CheckoutServiceServicer")
            .expect("class node present");
        assert_eq!(
            servicer.kind,
            NodeKind::ServiceClass,
            "a Servicer base class inside a generated *_pb2_grpc.py stub \
             must not be tagged GrpcService, got: {:?}",
            servicer.kind
        );
    }

    /// A real handler subclassing the generated base outside a `_pb2_grpc.py`
    /// file is unaffected — it's still tagged `GrpcService` as before.
    #[test]
    fn real_servicer_subclass_outside_generated_stub_is_still_tagged_grpc_service() {
        let code = r#"
class CheckoutServiceServicer(checkout_pb2_grpc.CheckoutServiceServicer):
    def PlaceOrder(self, request, context):
        return do_checkout(request)
"#;
        let mut parser = make_parser();
        let nodes = PythonExtractor::extract(
            Path::new("src/checkoutservice/main.py"),
            code,
            3,
            &mut parser,
        );
        let servicer = nodes
            .iter()
            .find(|n| n.name == "CheckoutServiceServicer")
            .expect("class node present");
        assert_eq!(servicer.kind, NodeKind::GrpcService);
    }

    /// `<Service>Stub(channel)` — a `grpc_tools.protoc`-generated client
    /// stub's real construction site — must be recorded as an RPC call to
    /// `<Service>`. Caught empirically scoring `mesh-mcp` against the real
    /// Online Boutique demo (`tests/golden/online-boutique.expected.yaml`):
    /// `recommendationservice`'s `demo_pb2_grpc.ProductCatalogServiceStub(channel)`
    /// was invisible to `find_dependents`/`analyze_grpc` before this fix.
    #[test]
    fn grpc_stub_construction_is_recorded_as_an_rpc_call() {
        let code = r#"
def get_product_catalog_stub(channel):
    return demo_pb2_grpc.ProductCatalogServiceStub(channel)

def list_recommendations(product_catalog_stub):
    return product_catalog_stub.ListProducts(demo_pb2.Empty())
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, relations) = PythonExtractor::extract_with_relations(
            Path::new("src/recommendationservice/recommendation_server.py"),
            code,
            0,
            &tree,
        );
        assert_eq!(
            relations.rpc_calls.len(),
            1,
            "expected exactly 1 rpc call, got: {:?}",
            relations.rpc_calls
        );
        assert_eq!(relations.rpc_calls[0].1.as_str(), "ProductCatalogService");
        assert_eq!(
            nodes[relations.rpc_calls[0].0].name.as_str(),
            "get_product_catalog_stub"
        );
    }

    /// A bare `<Something>Stub(...)` construction with no `_pb2_grpc`-module
    /// qualifier must NOT be recorded — a common Python testing idiom is a
    /// hand-written fake named after the real service it doubles for (e.g.
    /// `class PaymentServiceStub: ...` as a test double), and nothing
    /// distinguishes that from a real generated client without requiring the
    /// qualified `<proto>_pb2_grpc.<Service>Stub` shape.
    #[test]
    fn bare_stub_construction_without_pb2_grpc_qualifier_records_nothing() {
        let code = r#"
def make_fake_payment_client():
    return PaymentServiceStub()
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (_, relations) =
            PythonExtractor::extract_with_relations(Path::new("tests/fakes.py"), code, 0, &tree);
        assert!(
            relations.rpc_calls.is_empty(),
            "expected no rpc call from an unqualified Stub-named construction, got: {:?}",
            relations.rpc_calls
        );
    }

    /// A module-level stub construction (no enclosing function/class) has no
    /// legitimate node to attribute the call to and must be skipped, not
    /// mis-attributed to whichever `ContractNode` happens to be declared
    /// first in the file.
    #[test]
    fn module_level_stub_construction_attributes_to_a_module_node_not_the_first_unrelated_one() {
        let code = r#"
class Unrelated:
    pass

if __name__ == "__main__":
    channel = grpc.insecure_channel("localhost:50051")
    stub = demo_pb2_grpc.ProductCatalogServiceStub(channel)
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, relations) = PythonExtractor::extract_with_relations(
            Path::new("recommendation_server.py"),
            code,
            0,
            &tree,
        );
        assert_eq!(
            relations.rpc_calls.len(),
            1,
            "expected 1 rpc call, got: {:?}",
            relations.rpc_calls
        );
        let (idx, target) = &relations.rpc_calls[0];
        assert_eq!(target.as_str(), "ProductCatalogService");
        assert_ne!(
            nodes[*idx].name.as_str(),
            "Unrelated",
            "must not be misattributed to the first unrelated node"
        );
        assert_eq!(nodes[*idx].name.as_str(), "recommendation_server");
    }

    /// End-to-end: a Python client's `<Service>Stub(channel)` construction
    /// must actually resolve to a real `CallsRpc` edge through
    /// `ContractGraph::reconcile_edges` — not just produce the right raw
    /// `(idx, target)` tuple in isolation, which alone wouldn't catch a
    /// resolution-side naming mismatch. The server side here is a
    /// `GrpcService` node added directly, the same shape a `.proto`
    /// declaration produces (`proto.rs`'s extractor) — this is the actual
    /// resolution path the real Online Boutique fix (`docs/quality.md`)
    /// exercises: every golden-corpus repo's services are declared in a real
    /// `.proto` file, not resolved via Python's own `*Servicer` class naming
    /// alone.
    #[test]
    fn grpc_stub_resolves_to_a_real_edge_against_a_proto_declared_service() {
        let mut graph = ContractGraph::new();

        let service_id = graph.add_node(ContractNode {
            id: 0,
            name: CompactStr::new("CheckoutService"),
            kind: NodeKind::GrpcService,
            file_path: Path::new("protos/demo.proto").into(),
            line_start: 1,
            line_end: 1,
            package: CompactStr::new("hipstershop"),
            repo_id: 0,
            signature: Some(CompactStr::new("service CheckoutService")),
            docstring: None,
        });

        let client_code = r#"
def place_order(channel):
    stub = checkout_pb2_grpc.CheckoutServiceStub(channel)
    return stub.PlaceOrder(request)
"#;
        let mut parser = make_parser();
        let tree = parser.parse(client_code, None).expect("parse");
        let (client_nodes, client_relations) = PythonExtractor::extract_with_relations(
            Path::new("src/frontend/handlers.py"),
            client_code,
            1,
            &tree,
        );
        let client_ids: Vec<NodeId> = client_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (idx, target) in client_relations.rpc_calls {
            graph.add_rpc_call(client_ids[idx], target.as_str());
        }
        graph.reconcile_edges();

        let caller_id = client_ids[0];
        let has_edge = graph
            .all_edges()
            .iter()
            .any(|e| e.from == caller_id && e.to == service_id);
        assert!(
            has_edge,
            "expected a CallsRpc edge from the CheckoutServiceStub caller to the \
             proto-declared CheckoutService node, found edges: {:?}",
            graph.all_edges()
        );
    }

    /// A gRPC stub construction with zero prior def/class in the file (no
    /// enclosing declaration, and `nodes` still empty when the call is
    /// visited) must still be recorded via the lazily-created module node —
    /// not silently dropped by a stray `!nodes.is_empty()` guard meant only
    /// for the unrelated event-producer/consumer detection.
    #[test]
    fn grpc_stub_with_zero_prior_declarations_is_still_recorded() {
        let code = r#"
import grpc
import demo_pb2_grpc

channel = grpc.insecure_channel("localhost:50051")
stub = demo_pb2_grpc.ProductCatalogServiceStub(channel)
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, relations) =
            PythonExtractor::extract_with_relations(Path::new("client.py"), code, 0, &tree);
        assert_eq!(
            relations.rpc_calls.len(),
            1,
            "expected 1 rpc call even with zero prior declarations, got: {:?}",
            relations.rpc_calls
        );
        assert_eq!(relations.rpc_calls[0].1.as_str(), "ProductCatalogService");
        assert_eq!(nodes[relations.rpc_calls[0].0].name.as_str(), "client");
    }

    /// Plain `from x import y`: a symbol declared in one file and
    /// imported (and used) in another links the two through `find_dependents`.
    #[test]
    fn test_python_plain_import_dependency() {
        let producer_code = r#"
def greet_user(name):
    return f"Hello {name}"
"#;
        let consumer_code = r#"
from other import greet_user

def process():
    return greet_user("bob")
"#;

        let mut graph = ContractGraph::default();
        let mut parser = make_parser();

        let producer_nodes = PythonExtractor::extract(
            Path::new("services/other.py"),
            producer_code,
            1,
            &mut parser,
        );
        for node in producer_nodes {
            graph.add_node(node);
        }

        let consumer_tree = parser.parse(consumer_code, None).expect("parse");
        let (consumer_nodes, relations) = PythonExtractor::extract_with_relations(
            Path::new("services/main.py"),
            consumer_code,
            1,
            &consumer_tree,
        );
        let ids: Vec<_> = consumer_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (i, target) in relations.dependencies {
            graph.add_dependency(ids[i], target.as_str());
        }

        let dependents = graph.find_dependents("greet_user");
        assert!(
            dependents.iter().any(|n| n.name == "process"),
            "expected `process` (consumer of greet_user) in find_dependents, got: {:?}",
            dependents
                .iter()
                .map(|n| n.name.as_str())
                .collect::<Vec<_>>()
        );
    }

    /// Relative `from .x import y`: imports resolved through a relative path.
    #[test]
    fn test_python_relative_import_dependency() {
        let producer_code = r#"
def greet_user(name):
    return f"Hello {name}"
"#;
        let consumer_code = r#"
from .other import greet_user

def process():
    return greet_user("bob")
"#;

        let mut graph = ContractGraph::default();
        let mut parser = make_parser();

        let producer_nodes = PythonExtractor::extract(
            Path::new("services/other.py"),
            producer_code,
            1,
            &mut parser,
        );
        for node in producer_nodes {
            graph.add_node(node);
        }

        let consumer_tree = parser.parse(consumer_code, None).expect("parse");
        let (consumer_nodes, relations) = PythonExtractor::extract_with_relations(
            Path::new("services/main.py"),
            consumer_code,
            1,
            &consumer_tree,
        );
        let ids: Vec<_> = consumer_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (i, target) in relations.dependencies {
            graph.add_dependency(ids[i], target.as_str());
        }

        let dependents = graph.find_dependents("greet_user");
        assert!(
            dependents.iter().any(|n| n.name == "process"),
            "expected `process` (consumer of greet_user via relative import) in find_dependents, got: {:?}",
            dependents.iter().map(|n| n.name.as_str()).collect::<Vec<_>>()
        );
    }

    /// Confluent-kafka / aiokafka: a `.produce()` call in one file
    /// and a `.subscribe()` loop in another are linked through `analyze_impact`.
    #[test]
    fn test_python_kafka_producer_consumer_impact() {
        let producer_code = r#"
from confluent_kafka import Producer

def send_order_created(order):
    producer = Producer({"bootstrap.servers": "localhost"})
    producer.produce("orders", order)
"#;
        let consumer_code = r#"
from confluent_kafka import Consumer

def run_consumer_loop():
    consumer = Consumer({"bootstrap.servers": "localhost"})
    consumer.subscribe(["orders"])
    while True:
        msg = consumer.poll(1.0)
"#;

        let mut graph = ContractGraph::default();
        let mut parser = make_parser();

        let producer_tree = parser.parse(producer_code, None).expect("parse");
        let (producer_nodes, producer_relations) = PythonExtractor::extract_with_relations(
            Path::new("services/producer.py"),
            producer_code,
            1,
            &producer_tree,
        );
        let producer_ids: Vec<_> = producer_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (i, topic) in producer_relations.producers {
            graph.add_producer(producer_ids[i], topic.as_str());
        }

        let consumer_tree = parser.parse(consumer_code, None).expect("parse");
        let (consumer_nodes, consumer_relations) = PythonExtractor::extract_with_relations(
            Path::new("services/consumer.py"),
            consumer_code,
            1,
            &consumer_tree,
        );
        let consumer_ids: Vec<_> = consumer_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (i, topic) in consumer_relations.consumers {
            graph.add_consumer(consumer_ids[i], topic.as_str());
        }

        let impact = graph.analyze_impact("orders");
        assert!(impact
            .upstream_producers
            .iter()
            .any(|n| n.name == "send_order_created"));
        assert!(impact
            .downstream_consumers
            .iter()
            .any(|n| n.name == "run_consumer_loop"));
    }

    /// Celery: `.delay()` as a producer and `@app.task` as a
    /// consumer are linked through `analyze_impact`.
    #[test]
    fn test_python_celery_producer_consumer_impact() {
        let producer_code = r#"
from myapp.tasks import process_order

def handle_request(order_id):
    process_order.delay(order_id)
"#;
        // The consumer file imports its app (the gate reads the parsed imports, 9.0 T15).
        let consumer_code = r#"
from myapp.celery import app

@app.task
def process_order(order_id):
    pass
"#;

        let mut graph = ContractGraph::default();
        let mut parser = make_parser();

        let producer_tree = parser.parse(producer_code, None).expect("parse");
        let (producer_nodes, producer_relations) = PythonExtractor::extract_with_relations(
            Path::new("services/client.py"),
            producer_code,
            1,
            &producer_tree,
        );
        let producer_ids: Vec<_> = producer_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (i, task) in producer_relations.producers {
            graph.add_producer(producer_ids[i], task.as_str());
        }

        let consumer_tree = parser.parse(consumer_code, None).expect("parse");
        let (consumer_nodes, consumer_relations) = PythonExtractor::extract_with_relations(
            Path::new("services/tasks.py"),
            consumer_code,
            1,
            &consumer_tree,
        );
        let consumer_ids: Vec<_> = consumer_nodes
            .into_iter()
            .map(|n| graph.add_node(n))
            .collect();
        for (i, task) in consumer_relations.consumers {
            graph.add_consumer(consumer_ids[i], task.as_str());
        }

        let impact = graph.analyze_impact("process_order");
        assert!(impact
            .upstream_producers
            .iter()
            .any(|n| n.name == "handle_request"));
        assert!(impact
            .downstream_consumers
            .iter()
            .any(|n| n.name == "process_order"));
    }

    /// Topic names are frequently variables, not literals: the non-literal
    /// case must still surface the variable's name rather than being dropped.
    #[test]
    fn test_python_variable_topic_name_not_dropped() {
        let code = r#"
from confluent_kafka import Producer

TOPIC = "orders"

def send_event():
    producer = Producer({})
    producer.produce(TOPIC, b"data")
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, relations) = PythonExtractor::extract_with_relations(
            Path::new("services/producer.py"),
            code,
            1,
            &tree,
        );
        let idx = nodes
            .iter()
            .position(|n| n.name == "send_event")
            .expect("send_event node");

        assert!(
            relations
                .producers
                .iter()
                .any(|(i, topic)| *i == idx && topic.as_str() == "orders"),
            "expected the resolved constant value 'orders' to be emitted, got: {:?}",
            relations.producers
        );
    }

    /// A variable resolved via `find_assignment_in_root` must only count when its
    /// assignment is a string literal or a config read. `string_literal_value` finds the
    /// first and last quote characters in a node's raw text, so for `os.getenv('KAFKA_TOPIC')`
    /// it used to extract "KAFKA_TOPIC" (the env var's KEY) as if it were the topic. The
    /// site now records the `${KAFKA_TOPIC}` placeholder (resolved against the config files
    /// at fold time), never the bare key; an arbitrary call records nothing.
    #[test]
    fn test_python_topic_variable_assigned_from_non_literal() {
        let record = |assignment: &str| {
            let code = format!(
                "from confluent_kafka import Producer\n\n{assignment}\n\ndef send_event():\n    producer = Producer({{}})\n    producer.produce(TOPIC, b\"data\")\n"
            );
            let mut parser = make_parser();
            let tree = parser.parse(&code, None).expect("parse");
            let (_, relations) = PythonExtractor::extract_with_relations(
                Path::new("services/producer.py"),
                &code,
                1,
                &tree,
            );
            relations
                .producers
                .into_iter()
                .map(|(_, t)| t.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            record("TOPIC = os.getenv('KAFKA_TOPIC')"),
            ["${KAFKA_TOPIC}"]
        );
        assert_eq!(
            record("TOPIC = os.environ.get('KAFKA_TOPIC', 'orders')"),
            ["${KAFKA_TOPIC:orders}"]
        );
        assert_eq!(
            record("TOPIC = os.environ['KAFKA_TOPIC']"),
            ["${KAFKA_TOPIC}"]
        );
        assert!(record("TOPIC = compute_topic('KAFKA_TOPIC')").is_empty());
        assert!(record("TOPIC = os.getenv(KEY_NAME)").is_empty());
    }

    #[test]
    fn test_python_script_file_imports() {
        let script_code = r#"
import kafka

producer = kafka.KafkaProducer(bootstrap_servers='localhost:9092')
"#;
        let mut graph = ContractGraph::default();
        let mut parser = make_parser();
        let tree = parser.parse(script_code, None).expect("parse");
        let (nodes, relations) = PythonExtractor::extract_with_relations(
            Path::new("services/producer_script.py"),
            script_code,
            1,
            &tree,
        );
        assert_eq!(nodes.len(), 1, "expected 1 module node for script file");
        assert_eq!(nodes[0].name.as_str(), "producer_script");
        let ids: Vec<_> = nodes.into_iter().map(|n| graph.add_node(n)).collect();
        for (i, target) in relations.dependencies {
            graph.add_dependency(ids[i], target.as_str());
        }

        let dependents = graph.find_dependents("kafka");
        assert!(
            dependents.iter().any(|n| n.name == "producer_script"),
            "expected `producer_script` in find_dependents('kafka'), got: {:?}",
            dependents
                .iter()
                .map(|n| n.name.as_str())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_python_multi_stacked_decorators() {
        let code = r#"
@app.get("/items")
@login_required
@permission_required("admin")
def get_items():
    pass
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, _) =
            PythonExtractor::extract_with_relations(Path::new("app/routes.py"), code, 0, &tree);
        let endpoint = nodes
            .iter()
            .find(|n| n.name == "get_items")
            .expect("get_items node");
        assert_eq!(
            endpoint.kind,
            NodeKind::HttpEndpoint,
            "stacked decorators must correctly identify HttpEndpoint"
        );
    }

    /// A `@app.route(path, methods=[...])` decorator's real path and method
    /// used to be discarded entirely — only the Python function name was
    /// kept, with no record anywhere of the actual HTTP contract it serves.
    /// Verbatim shape from the real Bank of Anthos userservice.
    #[test]
    fn flask_route_path_and_method_are_surfaced_in_signature() {
        let code = r#"
@app.route('/users', methods=['POST'])
def create_user():
    pass
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, _) =
            PythonExtractor::extract_with_relations(Path::new("userservice.py"), code, 0, &tree);
        let node = nodes
            .iter()
            .find(|n| n.name == "create_user")
            .expect("create_user node");
        assert_eq!(node.kind, NodeKind::HttpEndpoint);
        assert_eq!(node.signature.as_deref(), Some("POST /users"));
    }

    /// `@app.route(path)` with no `methods=` keyword argument defaults to
    /// `GET`, matching Flask's own default.
    #[test]
    fn flask_route_with_no_methods_kwarg_defaults_to_get() {
        let code = r#"
@app.route('/version')
def version():
    pass
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, _) =
            PythonExtractor::extract_with_relations(Path::new("userservice.py"), code, 0, &tree);
        let node = nodes
            .iter()
            .find(|n| n.name == "version")
            .expect("version node");
        assert_eq!(node.signature.as_deref(), Some("GET /version"));
    }

    /// A route registered for multiple methods (`methods=['GET', 'POST']`)
    /// really does accept both — only capturing the first would misreport
    /// its actual HTTP contract.
    #[test]
    fn flask_route_with_multiple_methods_keeps_all_of_them() {
        let code = r#"
@app.route('/users/<int:id>', methods=['GET', 'POST'])
def user_detail():
    pass
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, _) =
            PythonExtractor::extract_with_relations(Path::new("userservice.py"), code, 0, &tree);
        let node = nodes
            .iter()
            .find(|n| n.name == "user_detail")
            .expect("user_detail node");
        assert_eq!(node.signature.as_deref(), Some("GET,POST /users/<int:id>"));
    }

    /// Flask's `@app.route(rule='/x')` — `rule` is a legitimate named
    /// parameter, not just a positional argument — must still be recognized
    /// as the route path, not silently dropped back to the plain function
    /// signature despite the node still being tagged `HttpEndpoint`.
    #[test]
    fn flask_route_with_keyword_only_rule_argument_is_recognized() {
        let code = r#"
@app.route(rule='/x')
def x_handler():
    pass
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, _) =
            PythonExtractor::extract_with_relations(Path::new("app.py"), code, 0, &tree);
        let node = nodes
            .iter()
            .find(|n| n.name == "x_handler")
            .expect("x_handler node");
        assert_eq!(node.signature.as_deref(), Some("GET /x"));
    }

    /// FastAPI/`APIRouter`-style `@router.<verb>(path)` gets its method
    /// directly from the attribute name, not a `methods=` keyword argument —
    /// a genuinely different shape from Flask's `@app.route`, sharing only
    /// the `@app.`/`@router.` prefix this file's caller gates on.
    #[test]
    fn fastapi_router_verb_decorator_is_surfaced_in_signature() {
        let code = r#"
@router.get("/health")
def health_check():
    pass
"#;
        let mut parser = make_parser();
        let tree = parser.parse(code, None).expect("parse");
        let (nodes, _) =
            PythonExtractor::extract_with_relations(Path::new("main.py"), code, 0, &tree);
        let node = nodes
            .iter()
            .find(|n| n.name == "health_check")
            .expect("health_check node");
        assert_eq!(node.kind, NodeKind::HttpEndpoint);
        assert_eq!(node.signature.as_deref(), Some("GET /health"));
    }
}
