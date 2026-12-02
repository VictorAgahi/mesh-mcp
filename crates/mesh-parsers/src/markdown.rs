use mesh_core::{
    ContractNode, DocSection, EdgeConfidence, FlowDirection, FlowEnd, FlowHop, FlowLimit,
    FlowOutcome, FlowSite, FlowStep, FlowStepKind, FlowTrace, GrpcTrace, ImpactFlow, ImpactMatrix,
    ImpactScope, RepoId,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub const MAX_OUTPUT_BYTES: usize = 48 * 1024; // 48 KB hard limit

/// Headroom kept out of a page's own budget for content `ToolRegistry::invoke` adds
/// around it: the bounded project-skill hint and the Git-operation
/// note, both prepended, plus slack for the header. Neither is passed into this crate,
/// so this is an upper bound on their combined size, not an exact count.
pub const NON_RESULT_RESERVE_BYTES: usize = 1536;

#[derive(Debug, Clone)]
pub struct SearchResult {
    pub file_path: String,
    pub line_start: usize,
    pub line_end: usize,
    pub language: String,
    pub snippet: String,
}

/// One HTTP route handler resolved by `analyze_impact` for a `VERB /path` target.
#[derive(Debug, Clone)]
pub struct RouteImpactEntry<'g> {
    /// The route as displayed (`PATCH /api/v1/events/:id/state`).
    pub route: String,
    pub node: &'g ContractNode,
    /// Edges the graph holds on the handler node, one rendered line each.
    pub edges: Vec<String>,
}

/// Position of one page of `smart_search` results within the full ranked set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchPage {
    /// Ranked matches across all pages.
    pub total: usize,
    /// `total` is only a lower bound (a fuzzy scan stopped once the page was full).
    pub total_is_lower_bound: bool,
    /// The requested offset: rank index of this page's first candidate.
    pub offset: usize,
    /// Rank index just past the last candidate this page considered. Candidates in
    /// `offset..end` that yielded no result (unreadable, oversized) are reported as
    /// skipped, so the shown range always meets `next_offset` exactly.
    pub end: usize,
    /// `offset` to request for the next page; `None` on the last page.
    pub next_offset: Option<usize>,
}

impl SearchPage {
    /// The whole result set on one page.
    pub fn single(total: usize) -> Self {
        Self {
            total,
            total_is_lower_bound: false,
            offset: 0,
            end: total,
            next_offset: None,
        }
    }
}

/// A human label for what a node declares. `NodeKind::ServiceClass` is the
/// indexer's generic "declaration" bucket (a TypeScript `const`, `enum` or
/// `function`, a C++ free function and a Java class all land in it), so printing
/// the enum variant told a reader that a constant was a service class. The label
/// is read from the declaration's own first line (`signature`), looking past
/// decorators, attributes and modifiers to the real declaration keyword. A shape
/// it does not recognise gets no kind (`None`) rather than a guess.
pub fn declaration_label(node: &ContractNode) -> Option<&'static str> {
    use mesh_core::NodeKind;
    let tokens = declaration_tokens(node.signature.as_deref().unwrap_or(""));
    let keyword = tokens.first().copied().unwrap_or("");
    // What follows `type X`: Go's `type X struct {` / `type X interface {` name
    // their real kind, `type X = ...` is an alias.
    let after_name = tokens.get(2).copied().unwrap_or("");
    let type_kind = || match after_name {
        "struct" => Some("struct"),
        "interface" => Some("interface"),
        "=" => Some("type alias"),
        // `type X<T> = ...`, `type X int`, `type X func()`: a type declaration,
        // not necessarily an alias.
        _ => Some("type"),
    };
    match node.kind {
        NodeKind::GrpcService => Some("gRPC service"),
        NodeKind::GrpcMethod => Some("gRPC method"),
        NodeKind::HttpEndpoint => Some("HTTP endpoint"),
        NodeKind::KafkaTopic => Some("Kafka topic"),
        NodeKind::EventStream => Some("event stream"),
        NodeKind::Queue => Some("queue"),
        NodeKind::ProtoMessage => Some("proto message"),
        NodeKind::PostProcessor => Some("post-processor"),
        NodeKind::Saga => Some("saga"),
        NodeKind::Module => Some("module"),
        NodeKind::Callable => Some("callable"),
        NodeKind::Schedule => Some("schedule"),
        NodeKind::Interface => match keyword {
            "type" => type_kind(),
            _ => Some("interface"),
        },
        NodeKind::ServiceClass => match keyword {
            "class" => Some("class"),
            "object" => Some("object"),
            // Kotlin `fun interface X`.
            "fun" if after_name_is_interface(&tokens) => Some("interface"),
            "function" | "func" | "def" | "fn" | "fun" | "sub" => Some("function"),
            "const" | "val" => Some("const"),
            "let" | "var" => Some("variable"),
            "enum" => Some("enum"),
            "type" => type_kind(),
            "typedef" => Some("type alias"),
            "interface" | "trait" | "protocol" => Some("interface"),
            "struct" | "record" => Some("struct"),
            "namespace" | "module" | "package" => Some("namespace"),
            // Unknown shape (nothing left after decorators, or a keyword we do
            // not know): no kind rather than a guess.
            _ => None,
        },
    }
}

fn after_name_is_interface(tokens: &[&str]) -> bool {
    tokens.get(1).copied() == Some("interface")
}

/// Skips one leading decorator or attribute (`@Name`, `@a.b(...)`, `#[...]`)
/// and returns the rest; `None` when `s` does not start with one. An
/// unterminated argument list swallows the rest (the real declaration is on a
/// line this signature does not have).
fn skip_decorator(s: &str) -> Option<&str> {
    let (rest, open, close) = match s.strip_prefix("#[") {
        Some(r) => (r, '[', ']'),
        None => {
            let r = s.strip_prefix('@')?;
            let end = r
                .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '.' | ':')))
                .unwrap_or(r.len());
            let after = &r[end..];
            match after.strip_prefix('(') {
                Some(args) => (args, '(', ')'),
                None => return Some(after),
            }
        }
    };
    let mut depth = 1usize;
    for (i, c) in rest.char_indices() {
        if c == open {
            depth += 1;
        } else if c == close {
            depth -= 1;
            if depth == 0 {
                return Some(&rest[i + c.len_utf8()..]);
            }
        }
    }
    Some("")
}

/// The words of a signature that name the declaration: leading decorators,
/// attributes and modifiers are looked past, so `@Injectable() export class X`
/// and `@app.route("/")\ndef f():` read as `class X` and `def f():`. Each word
/// is trimmed of trailing punctuation (`function*` is `function`, `X {` is `X`).
fn declaration_tokens(signature: &str) -> Vec<&str> {
    const MODIFIERS: &[&str] = &[
        "export",
        "default",
        "declare",
        "pub",
        "public",
        "private",
        "protected",
        "internal",
        "static",
        "async",
        "final",
        "sealed",
        "unsafe",
        "extern",
        "open",
        "data",
        "case",
        "partial",
        "readonly",
        "abstract",
        "override",
        "companion",
        "inline",
        "suspend",
        "value",
    ];
    let mut rest = signature.trim_start();
    let mut tokens = Vec::new();
    let mut leading = true;
    while !rest.is_empty() {
        if let Some(after) = skip_decorator(rest) {
            rest = after.trim_start();
            continue;
        }
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let (word, tail) = rest.split_at(end);
        rest = tail.trim_start();
        let trimmed = word.trim_end_matches(|c: char| !c.is_alphanumeric() && c != '=');
        let trimmed = if trimmed.is_empty() { word } else { trimmed };
        if leading && (word.starts_with("pub(") || MODIFIERS.contains(&trimmed)) {
            continue;
        }
        leading = false;
        tokens.push(trimmed);
        if tokens.len() >= 4 {
            break;
        }
    }
    tokens
}

/// The groups [`MarkdownFormatter::flow_groups`] found in a trace.
struct FlowGroups {
    members: Vec<Vec<usize>>,
    of_hop: Vec<Option<usize>>,
}

pub struct MarkdownFormatter;

impl MarkdownFormatter {
    /// Formats smart search results with AST decapitated snippets and affordance truncation
    pub fn format_search_results(query: &str, scope: &str, results: &[SearchResult]) -> String {
        Self::format_search_page(query, scope, results, &SearchPage::single(results.len()))
    }

    /// One rendered result entry, exactly as [`Self::format_search_page`] emits it
    /// (`idx` is 0-based within the page).
    pub fn format_search_entry(idx: usize, r: &SearchResult) -> String {
        let snippet = r.snippet.trim();
        // A snippet showing Markdown, a doc comment with an
        // example, or a raw string containing its own ```` ``` ```` line closed
        // this fence early, splitting the snippet across the entry boundary. The
        // fence is now longer than the longest run of backticks the snippet
        // itself contains, so no line inside it can ever close it.
        let fence = "`".repeat((longest_backtick_run(snippet) + 1).max(3));
        format!(
            "### [{}] `{}` (L{}-L{})\n{fence}{}\n{}\n{fence}\n\n",
            idx + 1,
            r.file_path,
            r.line_start,
            r.line_end,
            r.language,
            snippet
        )
    }

    /// Bytes of rendered entries ([`Self::format_search_entry`]) a paged caller may
    /// emit for `query`/`scope` while guaranteeing [`Self::format_search_page`] never
    /// falls back to its truncated output — which hides results without telling the
    /// caller where to resume. Reserves an upper bound of the header.
    pub fn search_page_entry_budget(query: &str, scope: &str) -> usize {
        const HEADER_FIXED_UPPER_BOUND: usize = 384;
        (MAX_OUTPUT_BYTES - NON_RESULT_RESERVE_BYTES)
            .saturating_sub(HEADER_FIXED_UPPER_BOUND + query.len() + scope.len())
    }

    /// [`Self::format_search_results`] for one page of a larger ranked result set:
    /// the header reports the full `total` and the range shown, and a footer tells
    /// the caller the exact `offset` to request next instead of re-running a
    /// broader query.
    pub fn format_search_page(
        query: &str,
        scope: &str,
        results: &[SearchResult],
        page: &SearchPage,
    ) -> String {
        let total = if page.total_is_lower_bound {
            format!("≥{}", page.total)
        } else {
            page.total.to_string()
        };
        let summary = if results.is_empty()
            && page.next_offset.is_none()
            && page.offset > 0
            && page.offset >= page.total
        {
            format!(
                "*No results at `offset: {}`: the result set has {total} match(es); request an offset below {}.*",
                page.offset, page.total
            )
        } else if page.offset == 0
            && page.next_offset.is_none()
            && !page.total_is_lower_bound
            && results.len() == page.total
        {
            format!("*Matches: {total} definitions found (AST-Decapitated)*")
        } else {
            let skipped = page
                .end
                .saturating_sub(page.offset)
                .saturating_sub(results.len());
            let skipped = if skipped > 0 {
                format!(", {skipped} unreadable/oversized skipped")
            } else {
                String::new()
            };
            format!(
                "*Matches: {total} definitions found (AST-Decapitated) — showing {}-{}{skipped}*",
                page.offset + 1,
                page.end
            )
        };
        let mut header =
            format!("## Search Results for `{query}` (Scope: `{scope}`)\n{summary}\n\n");

        let mut body = String::new();
        let mut scope_counts: HashMap<String, usize> = HashMap::new();

        for (idx, r) in results.iter().enumerate() {
            // Track sub-scope for truncation guidance
            let sub_scope = Self::extract_sub_scope(&r.file_path);
            *scope_counts.entry(sub_scope).or_default() += 1;

            let entry_str = Self::format_search_entry(idx, r);

            if header.len() + body.len() + entry_str.len() > MAX_OUTPUT_BYTES - 1024 {
                // Truncate with affordance guidance
                return Self::build_truncated_search_output(
                    &header,
                    &body,
                    idx,
                    results.len(),
                    query,
                    &scope_counts,
                );
            }

            body.push_str(&entry_str);
        }

        if let Some(next) = page.next_offset {
            body.push_str(&format!(
                "*More results: repeat the same call with `offset: {next}` for the next page (or narrow `scope`).*\n",
            ));
        }
        body.push_str(
            "*Tip: Use `smart_search(query: \"...\", scope: \"...\", include_body: true)` to expand an implementation.*\n",
        );

        header.push_str(&body);
        header
    }

    /// Groups a result's file path into a sub-scope for truncation guidance.
    /// Only `Normal` path components count — `RootDir`/`Prefix`/`CurDir` are
    /// skipped so an absolute path doesn't yield a bogus scope like `/Users`
    /// (the leading `/` treated as its own component) instead of the
    /// workspace-relative directory the caller actually cares about.
    fn extract_sub_scope(path: &str) -> String {
        // Borrows each component as `&str` (falling back to the lossy path
        // only for the rare non-UTF-8 one) instead of allocating a `String`
        // per component up front — only the first one or two are ever used.
        let mut components = Path::new(path).components().filter_map(|c| match c {
            std::path::Component::Normal(s) => Some(s.to_str().unwrap_or("?")),
            _ => None,
        });
        match (components.next(), components.next()) {
            (None, _) => "root".to_string(),
            (Some(first), None) => first.to_string(),
            (Some(first), Some(second)) => format!("{first}/{second}"),
        }
    }

    fn build_truncated_search_output(
        header: &str,
        body: &str,
        displayed_count: usize,
        total_count: usize,
        query: &str,
        scope_counts: &HashMap<String, usize>,
    ) -> String {
        let mut output = String::with_capacity(MAX_OUTPUT_BYTES);
        output.push_str(header);
        output.push_str(body);

        let mut sorted_scopes: Vec<(&String, &usize)> = scope_counts.iter().collect();
        sorted_scopes.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));

        let top_scope_name = sorted_scopes
            .first()
            .map(|(s, _)| s.as_str())
            .unwrap_or("services/target");

        let guidance = format!(
            "\n[PAYLOAD TRUNCATED at 48 KB: {displayed_count} matches displayed out of {total_count} total matches]\n\n\
            💡 GUIDANCE TO PREVENT TOKEN OVERFLOW:\n\
            - Your query matched broadly across multiple sub-directories.\n\
            - Top sub-scopes detected:\n"
        );
        output.push_str(&guidance);

        for (scope_name, count) in sorted_scopes.iter().take(3) {
            output.push_str(&format!("  ├── '{scope_name}' ({count} matches)\n"));
        }

        let action = format!(
            "\n👉 ACTION REQUIRED: Repeat 'smart_search' targeting one specific sub-scope, e.g.:\n\
               smart_search(query: \"{query}\", scope: \"{top_scope_name}\")\n"
        );
        output.push_str(&action);

        output
    }

    /// `dependents` pairs each result with a human-readable label for the
    /// service/root it was crawled from (e.g. its resolved root path). A raw
    /// substring dependency match can legitimately span several unrelated
    /// services that happen to share a locally-aliased package name (every
    /// service in a polyglot monorepo vendoring its own `genproto`, for
    /// instance) — flattening those into one undifferentiated list is how a
    /// caller ends up scanning dozens of irrelevant file paths by hand to
    /// N services" up front instead.
    /// `files_scanned` is the number of files the index actually parsed (the
    /// figure `mesh-mcp doctor` reports as indexed), not the number of files that
    /// carry a contract node.
    pub fn format_dependents(
        target: &str,
        dependents: &[(&ContractNode, String)],
        files_scanned: usize,
    ) -> String {
        // Totals (all pages) are the caller's to print: this renders one page.
        let mut out = format!("## Reverse dependencies of `{target}`\n\n");

        if dependents.is_empty() {
            let files_note = if files_scanned > 0 {
                format!("({files_scanned} indexed source files scanned across all workspace roots)")
            } else {
                "across any indexed workspace root".to_string()
            };
            out.push_str(&format!(
                "No dependents found importing this symbol or package {files_note} (0 dependents).\n*Exhaustive index check: verified by AST import graph. Do NOT perform redundant fallback text/grep searches.*\n"
            ));
            return out;
        }

        let mut groups: HashMap<&str, Vec<&ContractNode>> = HashMap::new();
        let mut group_order: Vec<&str> = Vec::new();
        for (node, label) in dependents {
            let bucket = groups.entry(label.as_str()).or_insert_with(|| {
                group_order.push(label.as_str());
                Vec::new()
            });
            bucket.push(node);
        }

        if group_order.len() > 1 {
            out.push_str(&format!(
                "*Matched across {} distinct services/roots — grouped below so \
                  same-named packages from unrelated services aren't flattened \
                  together.*\n\n",
                group_order.len()
            ));
        }

        let mut idx = 0;
        for label in group_order {
            let nodes = &groups[label];
            out.push_str(&format!("### {label} ({} match(es))\n\n", nodes.len()));
            for node in nodes {
                idx += 1;
                out.push_str(&format!(
                    "[{idx}] `{}`{}\n- **File**: `{}:{}-{}`\n- **Package**: `{}`\n\n",
                    node.name,
                    declaration_label(node)
                        .map(|l| format!(" ({l})"))
                        .unwrap_or_default(),
                    node.file_path.display(),
                    node.line_start,
                    node.line_end,
                    node.package
                ));
            }
        }

        out
    }

    pub fn format_grpc_trace(trace: &GrpcTrace) -> String {
        let mut out = format!(
            "## End-to-End gRPC Synchronous Trace for `{}`\n\n",
            trace.target
        );

        out.push_str("### 1. Protobuf Contract Definition\n");
        if let Some(proto) = trace.proto_definition {
            let pkg = &proto.package;
            let name = &proto.name;
            out.push_str(&format!(
                "- **File**: `{}:{}`\n- **FQCN**: `{pkg}/{name}`\n- **Signature**: `{}`\n\n",
                proto.file_path.display(),
                proto.line_start,
                proto.signature.as_deref().unwrap_or("N/A")
            ));
        } else {
            out.push_str("*No formal .proto definition indexed for this target.*\n\n");
        }
        if !trace.related_rpcs.is_empty() {
            const SHOWN: usize = 10;
            let names: Vec<String> = trace
                .related_rpcs
                .iter()
                .take(SHOWN)
                .map(|n| format!("`{}`", n.name))
                .collect();
            let more = trace.related_rpcs.len().saturating_sub(SHOWN);
            out.push_str(&format!(
                "*Not traced: {} other RPC(s)/service(s) whose name only contains `{}`: {}{}. \
                 Their handlers and clients are not listed below; pass one's exact name to trace it.*\n\n",
                trace.related_rpcs.len(),
                trace.target,
                names.join(", "),
                if more > 0 { format!(" (+{more} more)") } else { String::new() }
            ));
        }

        if trace.client_stubs.is_empty() && trace.service_level_clients.is_empty() {
            out.push_str(
                "### 2. Client Stubs: 0 (no literal call sites found in the indexed roots)\n",
            );
            let files_note = if trace.files_scanned > 0 {
                format!(
                    "({} contract-bearing files scanned across all workspace roots)",
                    trace.files_scanned
                )
            } else {
                "across all workspace roots".to_string()
            };
            out.push_str(&format!(
                "*AST scan {files_note} found no client stubs or invocation sites at literal call sites. A call whose method or service is built at runtime, or that lives in a root that is not indexed, is not seen.*\n\n"
            ));
        } else {
            out.push_str(&format!(
                "### 2. Client Stubs ({} found)\n",
                trace.client_stubs.len()
            ));
            for (stub, confidence) in &trace.client_stubs {
                out.push_str(&format!(
                    "- `{}` in `{}:{}` _(match: {})_\n",
                    stub.name,
                    stub.file_path.display(),
                    stub.line_start,
                    confidence.label()
                ));
            }
            if !trace.service_level_clients.is_empty() {
                if trace.client_stubs.is_empty() {
                    out.push_str(&format!(
                        "\n**No direct method call resolved**, but {} caller(s) construct a client for its \
                         service. Check if they invoke it dynamically before concluding it has no callers:\n",
                        trace.service_level_clients.len()
                    ));
                } else {
                    out.push_str(&format!(
                        "\n**Potential additional callers**: {} other caller(s) construct a client for this \
                         service without an explicit static method call resolved:\n",
                        trace.service_level_clients.len()
                    ));
                }
                for (client, confidence) in &trace.service_level_clients {
                    out.push_str(&format!(
                        "- `{}` in `{}:{}` _(service-level client, match: {})_\n",
                        client.name,
                        client.file_path.display(),
                        client.line_start,
                        confidence.label()
                    ));
                }
            }
            out.push('\n');
        }

        if trace.server_handlers.is_empty() {
            out.push_str(
                "### 3. Server Handlers / Controllers: 0 (no literal registrations found in the indexed roots)\n",
            );
            let files_note = if trace.files_scanned > 0 {
                format!("({} contract-bearing files checked)", trace.files_scanned)
            } else {
                "in any indexed workspace root".to_string()
            };
            out.push_str(&format!(
                "*AST scan found no server handler registered for this method {files_note}. A handler registered at runtime, or in a root that is not indexed, is not seen.*\n\n"
            ));
        } else {
            out.push_str(&format!(
                "### 3. Server Handlers / Controllers ({} found)\n",
                trace.server_handlers.len()
            ));
            for (handler, confidence) in &trace.server_handlers {
                // A handler declared with enum members / constants shows the RPC
                // they resolved to, then the decorator text it was written with.
                let shown = match trace.handler_rpc_names.get(&handler.id) {
                    Some(rpc) if rpc.as_str() != handler.name.as_str() => {
                        // The decorator arguments as written; the handler's own
                        // name (service and member recombined) only as a fallback.
                        let written = trace
                            .handler_declared_as
                            .get(&handler.id)
                            .map_or(handler.name.as_str(), String::as_str);
                        format!("`{rpc}` (declared as `{written}`)")
                    }
                    _ => format!("`{}`", handler.name),
                };
                out.push_str(&format!(
                    "- {} in `{}:{}` _(match: {})_\n",
                    shown,
                    handler.file_path.display(),
                    handler.line_start,
                    confidence.label()
                ));
            }
        }

        out
    }

    pub fn format_impact_flow(flow: &ImpactFlow) -> String {
        let mut out = format!(
            "## Asynchronous Causal Impact Analysis for `{}`\n\n",
            flow.target
        );

        if flow.upstream_producers.is_empty() {
            let files_note = if flow.files_scanned > 0 {
                format!(
                    "across {} contract-bearing files in all workspace roots",
                    flow.files_scanned
                )
            } else {
                "across indexed workspace roots".to_string()
            };
            out.push_str(&format!(
                "### 1. Upstream Event Producers: 0 found (literal call sites only)\n*No upstream producers statically resolved {files_note}; not proof of absence (runtime-resolved names and unindexed roots are invisible).*\n\n"
            ));
        } else {
            out.push_str(&format!(
                "### 1. Upstream Event Producers ({} found)\n",
                flow.upstream_producers.len()
            ));
            for p in &flow.upstream_producers {
                out.push_str(&format!(
                    "- `{}` in `{}:{}`\n",
                    p.name,
                    p.file_path.display(),
                    p.line_start
                ));
            }
            out.push('\n');
        }

        if flow.topics.is_empty() {
            out.push_str("### 2. Event Topics & Stream Hubs: 0 found\n*No explicit topics or streams resolved.*\n\n");
        } else {
            out.push_str(&format!(
                "### 2. Event Topics & Stream Hubs ({} found)\n",
                flow.topics.len()
            ));
            for t in &flow.topics {
                out.push_str(&format!(
                    "- `{}` ({:?}) in `{}`\n",
                    t.name,
                    t.kind,
                    t.file_path.display()
                ));
            }
            out.push('\n');
        }

        if flow.downstream_consumers.is_empty() {
            let files_note = if flow.files_scanned > 0 {
                format!(
                    "across {} contract-bearing files in all workspace roots",
                    flow.files_scanned
                )
            } else {
                "across indexed workspace roots".to_string()
            };
            out.push_str(&format!(
                "### 3. Downstream Consumers / Handlers: 0 found (literal registrations only)\n*No downstream consumers statically resolved {files_note}; not proof of absence (dynamic registration and unindexed roots are invisible).*\n\n"
            ));
        } else {
            out.push_str(&format!(
                "### 3. Downstream Consumers / Handlers ({} found)\n",
                flow.downstream_consumers.len()
            ));
            for c in &flow.downstream_consumers {
                out.push_str(&format!(
                    "- `{}` in `{}:{}`\n",
                    c.name,
                    c.file_path.display(),
                    c.line_start
                ));
            }
            out.push('\n');
        }

        if flow.related_sagas.is_empty() {
            out.push_str("### 4. Distributed Sagas & Post-Processors: 0 found\n*No related sagas or post-processors resolved.*\n\n");
        } else {
            out.push_str(&format!(
                "### 4. Distributed Sagas & Post-Processors ({} found)\n",
                flow.related_sagas.len()
            ));
            for s in &flow.related_sagas {
                out.push_str(&format!(
                    "- `{}` in `{}:{}`\n",
                    s.name,
                    s.file_path.display(),
                    s.line_start
                ));
            }
        }

        out
    }

    /// Renders one page of an [`ImpactMatrix`] as a compact
    /// Markdown table, paged like [`Self::format_search_page`]: rows from
    /// `offset`, at most `limit` of them and never more than fit the 48 KB
    /// payload budget; the footer names the exact `offset` of the next page.
    /// `roots` are the workspace roots indexed by `repo_id`: each row shows its
    /// root (relative to the roots' common parent) and its root-relative path.
    pub fn format_impact_matrix(
        matrix: &ImpactMatrix,
        roots: &[PathBuf],
        offset: usize,
        limit: usize,
    ) -> String {
        let labels = Self::root_labels(roots);
        let label_of = |repo: RepoId| -> &str {
            labels.get(repo as usize).map(String::as_str).unwrap_or("—")
        };
        let total = matrix.rows.len();
        let external = matrix
            .rows
            .iter()
            .filter(|r| r.scope == ImpactScope::External)
            .count();

        let mut header = format!("## Impact Matrix for `{}`\n", matrix.target);
        if !matrix.contracts.is_empty() {
            let shown: Vec<String> = matrix
                .contracts
                .iter()
                .take(5)
                .map(|c| {
                    format!(
                        "`{}/{}` (`{}`)",
                        c.package,
                        c.name,
                        Self::location(c, roots)
                    )
                })
                .collect();
            let more = matrix.contracts.len().saturating_sub(5);
            let more = if more > 0 {
                format!(" … and {more} more")
            } else {
                String::new()
            };
            header.push_str(&format!("*Contract(s): {}{more}*\n", shown.join(", ")));
        }
        let owners: Vec<String> = matrix
            .owner_roots
            .iter()
            .map(|r| format!("`{}`", label_of(*r)))
            .collect();
        header.push_str(&format!(
            "*Owner root(s): {} — INTERNAL = same root as the handlers implementing the contract (else its `.proto`, or the event producers); EXTERNAL = any other root or none.*\n",
            if owners.is_empty() {
                "none (every row is EXTERNAL)".to_string()
            } else {
                owners.join(", ")
            }
        ));

        if matrix.call_linked_hops {
            header.push_str(
                "*Past the first hop, the walk follows resolved calls (`Calls` edges) from each consumer to the publishes they reach, the chain engine of `trace_flow` (which shows each hop's call path, line by line).*\n",
            );
        }
        if matrix.file_linked_hops {
            header.push_str(
                "*Past the first hop, the walk follows producers declared in the same file as a consumer (a handler that re-emits): those rows are `heuristic`.*\n",
            );
        }
        let by_pattern = matrix.rows.iter().filter(|r| r.via_key.is_some()).count();
        if by_pattern > 0 {
            header.push_str(&format!(
                "*{by_pattern} row(s) are linked by a wildcard (`Via` names it): a subscription such as `kitchen.*` hears the concrete subject, a wildcard target is fed by the concrete subjects it covers. Matched by pattern, so `heuristic`; a Kafka or queue consumer and a site of another known broker are not linked.*\n"
            ));
        }
        if matrix.wildcard_cut {
            header.push_str(&format!(
                "**Wildcard producers cut**: more than {} concrete producers match this pattern; the rest are not listed. Query a concrete subject to see its producers.\n",
                mesh_core::MAX_WILDCARD_PRODUCERS
            ));
        }
        let indexed = |other_missing: bool, other: &str| -> String {
            if matrix.event_only_in_tests {
                "the event is indexed only in test files (`include_tests: true` lists them)"
                    .to_string()
            } else if other_missing {
                "the topic is indexed".to_string()
            } else {
                format!("{other} is indexed")
            }
        };
        if matrix.no_producer_resolved {
            header.push_str(&format!(
                "\n**No producer statically resolved** for this event outside tests: {}, but no literal producer call site was found across {} workspace roots. This is not proof that nothing emits it: the producer may publish under a name resolved at runtime (registry, config, template string) or live in a root that is not indexed.\n",
                indexed(matrix.no_consumer_resolved, "a consumer"),
                roots.len()
            ));
        }
        if matrix.no_consumer_resolved {
            header.push_str(&format!(
                "\n**No consumer statically resolved** for this event outside tests: {}, but no literal consumer registration was found across {} workspace roots. This is not proof that nobody consumes it: a consumer may be registered dynamically, through a pattern that is not in the config, or live in a root that is not indexed.\n",
                indexed(matrix.no_producer_resolved, "a producer"),
                roots.len()
            ));
        }
        if matrix.no_producer_resolved || matrix.no_consumer_resolved {
            let kind = match (matrix.no_producer_resolved, matrix.no_consumer_resolved) {
                (true, true) => "`topic_producer` or `topic_consumer`",
                (true, false) => "`topic_producer`",
                _ => "`topic_consumer`",
            };
            header.push_str(&format!(
                "*A `[[engines.contracts.patterns]]` of kind {kind} can close this gap for a project-specific registry (see SETUP.md).*\n"
            ));
        }
        if !matrix.unexpanded.is_empty() {
            let tail = if matrix.depth >= mesh_core::ContractGraph::MAX_IMPACT_DEPTH {
                "Their downstream is not shown.".to_string()
            } else {
                format!("Repeat with `depth: {}` to follow them.", matrix.depth + 1)
            };
            let level = if matrix.depth >= mesh_core::ContractGraph::MAX_IMPACT_DEPTH {
                format!("maximum depth {}", matrix.depth)
            } else {
                format!("depth {}", matrix.depth)
            };
            header.push_str(&format!(
                "\n**Depth limit reached** ({level}): {} consumer(s) were not expanded: {}. {tail}\n",
                matrix.unexpanded.len(),
                Self::node_labels(&matrix.unexpanded, roots, false)
            ));
        }
        if !matrix.chain_end.is_empty() {
            header.push_str(&format!(
                "\n**Chain ends** at {} consumer(s) with no statically resolved onward publish: {}. A terminal consumer is normal; if one of them publishes under a name resolved at runtime, the chain continues there.\n",
                matrix.chain_end.len(),
                Self::node_labels(&matrix.chain_end, roots, false)
            ));
        }
        if total == 0 {
            header.push_str(&format!(
                "\n*No gRPC handler/client or async producer/topic/consumer matched this target across {} indexed workspace roots (0 matches). Pass an exact proto method, service, or event/topic name. A name that only a runtime registry, config or template string produces is not indexed under that name: try the literal stream or topic of a neighbouring hop.*\n",
                roots.len()
            ));
            return header;
        }
        if offset >= total {
            header.push_str(&format!(
                "\n*No rows at `offset: {offset}`: the matrix has {total} row(s); request an offset below {total}.*\n"
            ));
            return header;
        }

        const FOOTER_UPPER_BOUND: usize = 160;
        const TABLE_HEAD: &str = "| # | Scope | Role | Element | Root | Location | Confidence | Via |\n|---|---|---|---|---|---|---|---|\n";
        let budget = (MAX_OUTPUT_BYTES - NON_RESULT_RESERVE_BYTES)
            .saturating_sub(header.len() + 128 + TABLE_HEAD.len() + FOOTER_UPPER_BOUND);
        let mut body = String::new();
        let mut end = offset;
        for (idx, row) in matrix
            .rows
            .iter()
            .enumerate()
            .skip(offset)
            .take(limit.max(1))
        {
            let via = match (&row.via_key, row.via) {
                (Some(k), _) => Self::code_cell(&format!(
                    "wildcard {}",
                    crate::flow_graph::shown_topic_text(k)
                )),
                (None, Some(v)) => Self::code_cell(&v.name),
                (None, None) => "—".to_string(),
            };
            let line = format!(
                "| {} | {} | {} | {} | {} | {} | {} | {} |\n",
                idx + 1,
                row.scope.label(),
                row.role.label(),
                Self::code_cell(&match row.broker {
                    Some(b) if row.channel_named => {
                        mesh_core::qualified_topic_key(b, &row.node.name)
                    }
                    Some(b) => format!("{} ({})", row.node.name, b.slug()),
                    None => row.node.name.to_string(),
                }),
                Self::code_cell(label_of(row.node.repo_id)),
                Self::code_cell(&Self::location(row.node, roots)),
                row.confidence.label(),
                via
            );
            // Always emit at least one row so a page always makes progress.
            if end > offset && body.len() + line.len() > budget {
                break;
            }
            body.push_str(&line);
            end = idx + 1;
        }

        let range = if offset == 0 && end == total {
            String::new()
        } else {
            format!(" — showing {}-{end}", offset + 1)
        };
        header.push_str(&format!(
            "*Rows: {total} ({external} EXTERNAL, {} INTERNAL){range}*\n\n",
            total - external
        ));
        header.push_str(TABLE_HEAD);
        header.push_str(&body);
        if end < total {
            header.push_str(&format!(
                "\n*More rows: repeat the same call with `offset: {end}` for the next page.*\n"
            ));
        }
        header
    }

    /// Renders one page of a [`FlowTrace`] (`trace_flow`, 9.0): the header and
    /// notes, then hops from `offset` in depth-first order, as many as fit the
    /// 48 KB budget (at least one, so a page always makes progress). Every step
    /// is one numbered line with its `path:line`; a `call` line gives the callee
    /// declaration first, then the call site.
    pub fn format_flow_trace(trace: &FlowTrace, roots: &[PathBuf], offset: usize) -> String {
        let forward = trace.direction == FlowDirection::Forward;
        let dir = if forward { "forward" } else { "reverse" };
        let total = trace.hops.len();
        let weakest = trace
            .hops
            .iter()
            .map(|h| h.chain_confidence)
            .max_by_key(|c| match c {
                EdgeConfidence::Exact => 0,
                EdgeConfidence::Heuristic => 1,
                EdgeConfidence::Ambiguous => 2,
            })
            .map_or("none", |c| c.label());
        let mut out = format!(
            "## Flow trace for `{}` ({dir})\n",
            Self::clamp_chars(&trace.target.replace('`', "'"), Self::NOTE_NAME_CHARS)
        );
        let more_entries = if trace.entries_more > 0 {
            format!(" (+{} more not followed, fan_out)", trace.entries_more)
        } else {
            String::new()
        };
        let entry = if trace.entries.is_empty() {
            "no match".to_string()
        } else {
            format!(
                "{} `{}`, {} entry site(s){more_entries}",
                trace.entry_kind,
                Self::clamp_chars(&trace.target.replace('`', "'"), Self::NOTE_NAME_CHARS),
                trace.entries.len(),
            )
        };
        out.push_str(&format!(
            "*Entry: {entry}. Bounds (clamped): event_depth {}, call_depth {}, fan_out {}. Hops: {total}; weakest chain confidence: {weakest}.*\n",
            trace.bounds.event_depth,
            trace.bounds.call_depth,
            trace.bounds.fan_out,
        ));
        let groups = Self::flow_groups(trace);
        let has_groups = !groups.members.is_empty();
        if forward {
            out.push_str("*A hop runs from an entry site (consumer, route, handler) through the resolved calls to a publish. A `call` line gives the callee declaration, then the call site. Hop 1.2 continues hop 1 through a topic it publishes. Confidence per step: exact / heuristic / ambiguous; a hop is as strong as its weakest step, a chain as its weakest hop.");
            if has_groups {
                out.push_str(" Hops that are only a same-file guess (no call path) are printed as one `Hop a-b` block per consume site: every publish in that file with what follows it, each under its own hop id (`already traced`: the topic was expanded earlier in this answer, a cycle or a join).");
            }
            out.push_str("*\n");
        } else {
            out.push_str("*A hop runs from a publish back through its callers to the entry site (consumer, route, handler) that reaches it. A `called by` line gives the caller declaration, then the call site. Hop 1.2 continues hop 1 through a topic its consumer listens to, back to that topic's producers. Confidence per step: exact / heuristic / ambiguous; a chain is as strong as its weakest hop.");
            if has_groups {
                out.push_str(" Hops that are only a same-file guess (no call path) are printed as one `Hop a-b` block per publish: every consumer in that file, each under its own hop id.");
            }
            out.push_str("*\n");
        }
        if trace.entries.is_empty() {
            out.push_str(&format!(
                "\n*No entry matched `{}` across {} indexed workspace roots (0 matches). Pass an event or topic name, a route written `VERB /path`, or a handler as `Class.method`; a handler is found only on a resolved entry -> publish call path or by its exact declaration name.*\n",
                Self::clamp_chars(&trace.target.replace('`', "'"), Self::NOTE_NAME_CHARS),
                roots.len()
            ));
            return out;
        }
        if offset == 0 {
            out.push_str(&Self::flow_notes(trace, roots));
        } else {
            out.push_str(
                "*Notes (depth limits, chain ends, caps) are on the first page (`offset: 0`).*\n",
            );
        }
        if offset >= total {
            out.push_str(&format!(
                "\n*No hops at `offset: {offset}`: the trace has {total} hop(s); request an offset below {total}.*\n"
            ));
            return out;
        }
        const FOOTER_UPPER_BOUND: usize = 160;
        let budget = (MAX_OUTPUT_BYTES - NON_RESULT_RESERVE_BYTES)
            .saturating_sub(out.len() + 128 + FOOTER_UPPER_BOUND);
        let mut body = String::new();
        let mut end = offset;
        // Groups printed on this page, and the hops of this range whose group was printed on an
        // earlier page (a group's members are separated by their children, so a page can start
        // between two of them).
        let mut printed: Vec<usize> = Vec::new();
        let mut elsewhere: Vec<(usize, usize)> = Vec::new();
        for (i, hop) in trace.hops.iter().enumerate().skip(offset) {
            let block = match groups.of_hop[i] {
                // A grouped hop is printed with its group: at the first member, or at the page
                // start when a page begins inside the group.
                Some(g) if groups.members[g][0] == i || i == offset => {
                    printed.push(g);
                    Self::flow_group(trace, &groups.members[g], roots)
                }
                Some(g) => {
                    if !printed.contains(&g) {
                        elsewhere.push((g, i));
                    }
                    String::new()
                }
                None => Self::flow_hop(trace, hop, roots),
            };
            // Never break before a member already printed with its group: no page ends inside one.
            if end > offset && !block.is_empty() && body.len() + block.len() > budget {
                break;
            }
            body.push_str(&block);
            end += 1;
        }
        if offset > 0 || end < total {
            out.push_str(&format!(
                "*Showing hops {}-{end} of {total}.*\n",
                offset + 1
            ));
        }
        if let Some(note) = Self::flow_elsewhere_note(trace, &groups, &elsewhere, end) {
            out.push_str(&note);
        }
        out.push_str(&body);
        if end < total {
            out.push_str(&format!(
                "\n*More hops: repeat the same call with `offset: {end}` for the next page.*\n"
            ));
        }
        out
    }

    /// Which hops of a page are not printed on it because their same-file block sits on an earlier
    /// page: their ids, the block and the `offset` that prints it. `elsewhere` holds
    /// `(group, hop index)` pairs of the page, `end` is the page's end (hops past it are not listed).
    fn flow_elsewhere_note(
        trace: &FlowTrace,
        groups: &FlowGroups,
        elsewhere: &[(usize, usize)],
        end: usize,
    ) -> Option<String> {
        const MAX_BLOCKS: usize = 8;
        let mut blocks: Vec<usize> = elsewhere.iter().map(|(g, _)| *g).collect();
        blocks.dedup();
        blocks.sort_unstable();
        blocks.dedup();
        if blocks.is_empty() {
            return None;
        }
        let mut parts: Vec<String> = Vec::new();
        for &g in blocks.iter().take(MAX_BLOCKS) {
            let ids: Vec<&str> = elsewhere
                .iter()
                .filter(|(eg, i)| *eg == g && *i < end)
                .filter_map(|(_, i)| trace.hops.get(*i).map(|h| h.id.as_str()))
                .collect();
            let (Some(&first), Some(&last)) = (groups.members[g].first(), groups.members[g].last())
            else {
                continue;
            };
            let name = |i: usize| trace.hops.get(i).map_or("?", |h| h.id.as_str());
            parts.push(format!(
                "{} in the block `Hop {}-{}` (`offset: {first}`)",
                Self::compact_ids(&ids),
                name(first),
                name(last)
            ));
        }
        if blocks.len() > MAX_BLOCKS {
            parts.push(format!("+{} more block(s)", blocks.len() - MAX_BLOCKS));
        }
        Some(format!(
            "*Hops of this range that belong to a same-file block printed on an earlier page, not repeated here: {}.*\n",
            parts.join("; ")
        ))
    }

    /// `` `name` `` with backticks neutralised and a bounded length.
    fn flow_name(name: &str) -> String {
        format!(
            "`{}`",
            Self::clamp_chars(&name.replace(['`', '\n', '\r'], "'"), Self::NOTE_NAME_CHARS)
        )
    }

    /// `path:line` of `file` at `line`, root-relative for `repo`.
    fn flow_place(file: &Path, line: usize, repo: RepoId, roots: &[PathBuf]) -> String {
        match roots
            .get(repo as usize)
            .and_then(|root| file.strip_prefix(root).ok())
        {
            Some(rel) => format!("{}:{line}", Self::slash_path(rel)),
            None => format!("{}:{line}", file.display()),
        }
    }

    /// One step as text, without its number. `rooted` puts the root label in front of the
    /// location (a step of a group is in the same file as the group's first step, so it omits it).
    fn flow_step_text(step: &FlowStep, forward: bool, roots: &[PathBuf], rooted: bool) -> String {
        let place = |node: &ContractNode| {
            if rooted {
                Self::rooted_location(node, roots)
            } else {
                Self::location(node, roots)
            }
        };
        let at = format!("`{}`", place(step.node));
        let topic = step
            .topic
            .as_deref()
            .map(|t| format!(" {}", Self::flow_name(t)))
            .unwrap_or_default();
        match step.kind {
            FlowStepKind::Call => {
                let site = match (step.call_file, step.call_line) {
                    (Some(f), Some(l)) => {
                        format!(" at `{}`", Self::flow_place(f, l, step.node.repo_id, roots))
                    }
                    _ => String::new(),
                };
                let via = step
                    .via
                    .as_deref()
                    .map(|v| format!("{v}, "))
                    .unwrap_or_default();
                format!(
                    "{} {} ({at}){site} [{via}{}]",
                    if forward { "call" } else { "called by" },
                    Self::flow_name(&step.node.name),
                    step.confidence.label()
                )
            }
            kind => {
                let verb = match kind {
                    FlowStepKind::Consume => "consume",
                    FlowStepKind::Produce => "produce",
                    FlowStepKind::Route => "route",
                    FlowStepKind::Cron => "cron",
                    _ => "handler",
                };
                let label = match kind {
                    FlowStepKind::Consume | FlowStepKind::Produce => topic,
                    // shortcut: the route is shown without the root's configured
                    // HTTP prefix (`[http] prefixes`); pass it in when a user asks.
                    FlowStepKind::Route => format!(
                        " {}",
                        Self::flow_name(
                            &mesh_core::routes::display_route(step.node, None)
                                .unwrap_or_else(|| step.node.name.to_string())
                        )
                    ),
                    _ => format!(" {}", Self::flow_name(&step.node.name)),
                };
                let within = step
                    .within
                    .map(|c| format!(", in {} (`{}`)", Self::flow_name(&c.name), place(c)))
                    .unwrap_or_default();
                format!(
                    "{verb}{label} at {at}{within} [{}]",
                    step.confidence.label()
                )
            }
        }
    }

    /// What follows a hop, one text per topic (`` `topic`: what ``). `compact` writes a run of three
    /// or more consecutive sibling hop ids as `a-b` (the grouped blocks list many).
    fn flow_next_texts(
        trace: &FlowTrace,
        hop: &FlowHop,
        compact: bool,
        own_topic: Option<&str>,
    ) -> Vec<String> {
        let counterpart = if trace.direction == FlowDirection::Forward {
            "consumer"
        } else {
            "producer"
        };
        hop.next
            .iter()
            .enumerate()
            .map(|(k, nx)| {
                let what = match &nx.outcome {
                    FlowOutcome::Followed(ids) => {
                        let names: Vec<&str> = ids
                            .iter()
                            .filter_map(|&i| trace.hops.get(i))
                            .map(|h| h.id.as_str())
                            .collect();
                        if compact {
                            format!("continues in hop {}", Self::compact_ids(&names))
                        } else {
                            format!("continues in hop {}", names.join(", "))
                        }
                    }
                    FlowOutcome::NoCounterpart => {
                        // A concrete subject next to a wildcard of the same hop that covers it and has
                        // consumers: the wildcard's own outcome says what follows.
                        let covering = hop.next.iter().find(|o| {
                            !matches!(o.outcome, FlowOutcome::NoCounterpart)
                                && mesh_core::is_subject_pattern(&o.topic)
                                && !mesh_core::is_subject_pattern(&nx.topic)
                                && mesh_core::subject_matches(&o.topic, &nx.topic)
                        });
                        match covering {
                            Some(w) => format!(
                                "no direct {counterpart} (covered by {})",
                                Self::flow_name(&w.topic)
                            ),
                            None => format!("no {counterpart} statically resolved (chain end)"),
                        }
                    }
                    FlowOutcome::DepthLimit(n) => {
                        format!(
                            "**Depth limit reached**: {n} {counterpart}(s) not expanded (event_depth {}{})",
                            trace.bounds.event_depth,
                            if trace.bounds.event_depth >= mesh_core::MAX_EVENT_DEPTH {
                                ", the maximum".to_string()
                            } else {
                                format!(
                                    "; repeat with `event_depth: {}`",
                                    trace.bounds.event_depth + 1
                                )
                            }
                        )
                    }
                    FlowOutcome::HopLimit => format!(
                        "not traced: the hop limit ({}) stopped the trace first",
                        mesh_core::MAX_FLOW_HOPS
                    ),
                    FlowOutcome::AlreadyTraced if compact => "already traced".to_string(),
                    FlowOutcome::AlreadyTraced => {
                        "already traced in this answer (cycle or join), not expanded again"
                            .to_string()
                    }
                };
                let more = if nx.more > 0 {
                    format!(
                        ", +{} more {counterpart}(s) not followed (fan_out {})",
                        nx.more, trace.bounds.fan_out
                    )
                } else {
                    String::new()
                };
                // A grouped line names the topic it publishes first: the first outcome is that topic's.
                if k == 0 && own_topic == Some(nx.topic.as_str()) {
                    return format!("{what}{more}");
                }
                format!("{}: {what}{more}", Self::flow_name(&nx.topic))
            })
            .collect()
    }

    /// Hop ids with each run of three or more consecutive siblings (`1.1.1`, `1.1.2`, `1.1.3`)
    /// written `1.1.1-1.1.3`.
    fn compact_ids(ids: &[&str]) -> String {
        let key = |id: &str| -> Option<(String, u64)> {
            let (prefix, last) = id.rsplit_once('.').unwrap_or(("", id));
            Some((prefix.to_string(), last.parse().ok()?))
        };
        let mut out: Vec<String> = Vec::new();
        let mut i = 0;
        while i < ids.len() {
            let mut j = i;
            if let Some((prefix, n)) = key(ids[i]) {
                while j + 1 < ids.len()
                    && key(ids[j + 1])
                        .is_some_and(|(p, m)| p == prefix && m == n + (j + 1 - i) as u64)
                {
                    j += 1;
                }
            }
            if j >= i + 2 {
                out.push(format!("{}-{}", ids[i], ids[j]));
                i = j + 1;
            } else {
                out.push(ids[i].to_string());
                i += 1;
            }
        }
        out.join(", ")
    }

    fn flow_hop(trace: &FlowTrace, hop: &FlowHop, roots: &[PathBuf]) -> String {
        let forward = trace.direction == FlowDirection::Forward;
        let mut out = format!(
            "\n### Hop {} (level {}, {}; chain {}){}\n",
            hop.id,
            hop.level,
            hop.confidence.label(),
            hop.chain_confidence.label(),
            if hop.fallback {
                " - same file, no call path (legacy rule, heuristic)"
            } else {
                ""
            }
        );
        for (i, step) in hop.steps.iter().enumerate() {
            out.push_str(&format!(
                "{}. {}\n",
                i + 1,
                Self::flow_step_text(step, forward, roots, true)
            ));
        }
        let raise = if forward { "publish" } else { "entry" };
        match hop.end {
            Some(FlowEnd::ChainEnd) => out.push_str(&format!(
                "-> **Chain end**: no statically resolved {raise} {} (within call_depth {}). If one is resolved at runtime (registry, config, template string), the chain continues there.\n",
                if forward { "is reached from here" } else { "reaches this publish" },
                trace.bounds.call_depth
            )),
            Some(FlowEnd::Origin) => out.push_str("-> Chain starts here.\n"),
            Some(FlowEnd::CallDepthLimit) => out.push_str(&format!(
                "-> **Call depth limit reached** (call_depth {}): the call walk stopped before reaching a {raise}; this is a bound, not a chain end. Raise `call_depth` (max {}).\n",
                trace.bounds.call_depth,
                mesh_core::MAX_CALL_DEPTH
            )),
            None => {}
        }
        for text in Self::flow_next_texts(trace, hop, false, None) {
            out.push_str(&format!("-> {text}\n"));
        }
        out
    }

    /// The same-file guesses of a trace (`FlowHop::fallback`: a consume site linked to every publish
    /// of its file by the legacy rule, no call path): the hops of one consume site under one parent
    /// form a group when there are two or more. `members[g]` lists a group's hop indexes in trace
    /// order, `of_hop[i]` the group of hop `i`.
    fn flow_groups(trace: &FlowTrace) -> FlowGroups {
        let mut by_site: std::collections::HashMap<(Option<usize>, u32), Vec<usize>> =
            std::collections::HashMap::new();
        for (i, hop) in trace.hops.iter().enumerate() {
            if let (true, 2, Some(first)) = (hop.fallback, hop.steps.len(), hop.steps.first()) {
                by_site
                    .entry((hop.parent, first.node.id))
                    .or_default()
                    .push(i);
            }
        }
        let mut members: Vec<Vec<usize>> = by_site.into_values().filter(|v| v.len() > 1).collect();
        members.sort();
        let mut of_hop = vec![None; trace.hops.len()];
        for (g, list) in members.iter().enumerate() {
            for &i in list {
                of_hop[i] = Some(g);
            }
        }
        FlowGroups { members, of_hop }
    }

    /// One block for a group of same-file guesses: the consume site once, then each publish of its
    /// file (forward; in reverse each consumer of the publish's file) with what follows it. Nothing is
    /// dropped: every member keeps its hop id, the hops continuing it follow as usual.
    fn flow_group(trace: &FlowTrace, members: &[usize], roots: &[PathBuf]) -> String {
        let forward = trace.direction == FlowDirection::Forward;
        let hops: Vec<&FlowHop> = members.iter().filter_map(|&i| trace.hops.get(i)).collect();
        let (Some(first), Some(last)) = (hops.first(), hops.last()) else {
            return String::new();
        };
        let Some(start) = first.steps.first() else {
            return String::new();
        };
        let weakest = |f: fn(&FlowHop) -> EdgeConfidence| {
            hops.iter()
                .map(|h| f(h))
                .max_by_key(|c| match c {
                    EdgeConfidence::Exact => 0,
                    EdgeConfidence::Heuristic => 1,
                    EdgeConfidence::Ambiguous => 2,
                })
                .map_or("none", |c| c.label())
        };
        let group_confidence = weakest(|h| h.confidence);
        let mut out = format!(
            "\n### Hop {}-{} (level {}, {}; chain {}) - same file, no call path (legacy rule, heuristic)\n",
            first.id,
            last.id,
            first.level,
            group_confidence,
            weakest(|h| h.chain_confidence),
        );
        // A fan-out cap that cut this site's list is stated here, not only in the notes.
        let cut: usize = trace
            .limits
            .iter()
            .filter_map(|l| match l {
                FlowLimit::FanOut(s, _, more)
                    if *s.file == *start.node.file_path
                        && s.line == start.node.line_start
                        && s.name == start.node.name =>
                {
                    Some(*more)
                }
                _ => None,
            })
            .sum();
        let (what, noun) = if forward {
            ("MAY publish", "publish site(s)")
        } else {
            ("MAY be reached from", "consumer site(s)")
        };
        out.push_str(&format!(
            "{}, then in this file it {what} (same-file guess, no call path): {} {noun}{}\n",
            Self::flow_step_text(start, forward, roots, true),
            hops.len(),
            if cut > 0 {
                format!(
                    ", +{cut} more not followed (fan_out {})",
                    trace.bounds.fan_out
                )
            } else {
                String::new()
            }
        ));
        for hop in hops {
            let Some(step) = hop.steps.last() else {
                continue;
            };
            let nexts = Self::flow_next_texts(trace, hop, true, step.topic.as_deref());
            let mut text = Self::flow_step_text(step, forward, roots, false);
            // The group line says its confidence once; a member that differs keeps its own.
            if step.confidence.label() == group_confidence {
                if let Some(t) = text.strip_suffix(&format!(" [{}]", step.confidence.label())) {
                    text = t.to_string();
                }
            }
            out.push_str(&format!(
                "- {} {}{}\n",
                hop.id,
                text,
                if nexts.is_empty() {
                    String::new()
                } else {
                    format!(": {}", nexts.join("; "))
                }
            ));
        }
        out
    }

    /// Notes of the first page: depth limits, chain ends, bounds hit.
    fn flow_notes(trace: &FlowTrace, roots: &[PathBuf]) -> String {
        let mut out = String::new();
        let counterpart = if trace.direction == FlowDirection::Forward {
            "consumer"
        } else {
            "producer"
        };
        if !trace.unexpanded.is_empty() {
            out.push_str(&format!(
                "\n**Depth limit reached** (event_depth {}): {} {counterpart}(s) were not expanded: {}.\n",
                trace.bounds.event_depth,
                trace.unexpanded.len(),
                Self::node_labels(&trace.unexpanded, roots, true)
            ));
        }
        if !trace.chain_end.is_empty() {
            out.push_str(&format!(
                "\n**Chain ends** at {} site(s) with no statically resolved onward {}: {}.\n",
                trace.chain_end.len(),
                if trace.direction == FlowDirection::Forward {
                    "publish"
                } else {
                    "entry"
                },
                Self::node_labels(&trace.chain_end, roots, true)
            ));
        }
        let call_depth: Vec<&FlowLimit> = trace
            .limits
            .iter()
            .filter(|l| matches!(l, FlowLimit::CallDepth(_)))
            .collect();
        let fan_out: Vec<&FlowLimit> = trace
            .limits
            .iter()
            .filter(|l| matches!(l, FlowLimit::FanOut(..)))
            .collect();
        let label = |s: &FlowSite| -> String {
            format!(
                "{} (`{}{}`)",
                Self::flow_name(&s.name),
                Self::root_prefix(s.repo_id, roots),
                Self::flow_place(&s.file, s.line, s.repo_id, roots)
            )
        };
        if !call_depth.is_empty() {
            let mut shown: Vec<String> = call_depth
                .iter()
                .take(Self::NOTE_LABELS)
                .filter_map(|l| match l {
                    FlowLimit::CallDepth(s) => Some(label(s)),
                    _ => None,
                })
                .collect();
            if call_depth.len() > Self::NOTE_LABELS {
                shown.push(format!("+{} more", call_depth.len() - Self::NOTE_LABELS));
            }
            out.push_str(&format!(
                "\n**Call depth limit reached** (call_depth {}) at {} callable(s) with further calls: {}. Raise `call_depth` (max {}).\n",
                trace.bounds.call_depth,
                call_depth.len(),
                shown.join(", "),
                mesh_core::MAX_CALL_DEPTH
            ));
        }
        if !fan_out.is_empty() {
            let mut shown: Vec<String> = fan_out
                .iter()
                .take(Self::NOTE_LABELS)
                .filter_map(|l| match l {
                    FlowLimit::FanOut(s, _, more) => Some(format!("{} +{more} more", label(s))),
                    _ => None,
                })
                .collect();
            if fan_out.len() > Self::NOTE_LABELS {
                shown.push(format!("+{} more", fan_out.len() - Self::NOTE_LABELS));
            }
            out.push_str(&format!(
                "\n**Fan-out limit reached** (fan_out {}): {}. Raise `fan_out` (max {}).\n",
                trace.bounds.fan_out,
                shown.join(", "),
                mesh_core::MAX_FAN_OUT
            ));
        }
        if trace.capped {
            out.push_str(&format!(
                "\n**Hop limit reached**: the trace stopped at {} hops. Narrow the entry or lower `event_depth`.\n",
                mesh_core::MAX_FLOW_HOPS
            ));
        }
        if trace.hidden > 0 {
            out.push_str(&format!(
                "\n*{} site(s) in test files left out (`include_tests: true` to follow them).*\n",
                trace.hidden
            ));
        }
        out
    }

    /// Most handlers [`Self::format_route_impact`] lists.
    pub const MAX_ROUTE_ENTRIES: usize = 25;

    /// `analyze_impact` answer for a `VERB /path` target: the handler(s) the route
    /// resolves to and the edges the graph holds on them. When nothing matched, the
    /// nearest routes instead of the generic proto/event hint.
    pub fn format_route_impact(
        target: &str,
        entries: &[RouteImpactEntry],
        total_handlers: usize,
        nearest: &[(String, &ContractNode)],
        hidden_tests: usize,
        roots: &[PathBuf],
    ) -> String {
        const MAX_ENTRIES: usize = MarkdownFormatter::MAX_ROUTE_ENTRIES;
        const MAX_EDGES: usize = 12;
        let labels = Self::root_labels(roots);
        let label_of = |repo: RepoId| -> &str {
            labels.get(repo as usize).map(String::as_str).unwrap_or("—")
        };
        let mut out = format!(
            "## Impact for HTTP route `{}`\n",
            target.replace(['\n', '\r', '`'], " ")
        );
        if entries.is_empty() {
            out.push_str(&format!(
                "\n*No HTTP route matches this target across {} indexed workspace roots (0 matches). Verb is case-insensitive and path parameter names are ignored (`:id`, `{{id}}`, `<id>`, `[id]` are the same); a configured `http_prefix` is optional.*\n",
                roots.len()
            ));
            if hidden_tests > 0 {
                out.push_str(&format!(
                    "*{hidden_tests} route(s) match only in test files (`include_tests: true` to list them).*\n"
                ));
            }
            if nearest.is_empty() {
                out.push_str("*The graph holds no other HTTP routes.*\n");
            } else {
                out.push_str("\nNearest routes (same prefix or same verb):\n\n");
                out.push_str("| Route | Handler | Root | Location |\n|---|---|---|---|\n");
                for (route, node) in nearest {
                    out.push_str(&format!(
                        "| {} | {} | {} | {} |\n",
                        Self::code_cell(route),
                        Self::code_cell(&node.name),
                        Self::code_cell(label_of(node.repo_id)),
                        Self::code_cell(&Self::location(node, roots)),
                    ));
                }
            }
            return out;
        }
        out.push_str(&format!(
            "*Handlers: {} (route matched on path structure, parameter names ignored).*\n\n",
            total_handlers
        ));
        out.push_str("| # | Route | Handler | Root | Location |\n|---|---|---|---|---|\n");
        for (idx, e) in entries.iter().take(MAX_ENTRIES).enumerate() {
            out.push_str(&format!(
                "| {} | {} | {} | {} | {} |\n",
                idx + 1,
                Self::code_cell(&e.route),
                Self::code_cell(&e.node.name),
                Self::code_cell(label_of(e.node.repo_id)),
                Self::code_cell(&Self::location(e.node, roots)),
            ));
        }
        if total_handlers > entries.len() {
            out.push_str(&format!(
                "\n*{} more handler(s) not listed.*\n",
                total_handlers - entries.len()
            ));
        }
        for e in entries.iter().take(MAX_ENTRIES) {
            if e.edges.is_empty() {
                continue;
            }
            out.push_str(&format!(
                "\nGraph edges on `{}`:\n",
                e.node.name.replace('`', "'")
            ));
            for line in e.edges.iter().take(MAX_EDGES) {
                out.push_str(&format!("- {line}\n"));
            }
            if e.edges.len() > MAX_EDGES {
                out.push_str(&format!("- ... {} more\n", e.edges.len() - MAX_EDGES));
            }
        }
        out.push_str(
            "\n*Scope: the handler only. The graph models no cross-repo edge for HTTP clients (a `fetch`, `axios` or `HttpService` call to this route is not linked), so callers of the route are NOT listed; search the consuming repos for the path with your usual tools.*\n",
        );
        if hidden_tests > 0 {
            out.push_str(&format!(
                "*{hidden_tests} route(s) in test files left out (`include_tests: true` to list them).*\n"
            ));
        }
        out
    }

    /// Most node labels a header note lists; the rest is a "+K more" marker.
    const NOTE_LABELS: usize = 5;
    /// Longest name and location shown in a header note label, in characters.
    const NOTE_NAME_CHARS: usize = 80;
    const NOTE_LOC_CHARS: usize = 100;

    pub(crate) fn clamp_chars(text: &str, max: usize) -> String {
        if text.chars().count() <= max {
            return text.to_string();
        }
        let cut: String = text.chars().take(max.saturating_sub(3)).collect();
        format!("{cut}...")
    }

    /// Up to [`Self::NOTE_LABELS`] `name (location)` labels with bounded length,
    /// then `+K more`: the notes sit outside paging and repeat on every page.
    fn node_labels(nodes: &[&ContractNode], roots: &[PathBuf], rooted: bool) -> String {
        let mut out: Vec<String> = nodes
            .iter()
            .take(Self::NOTE_LABELS)
            .map(|n| {
                format!(
                    "`{}` (`{}`)",
                    Self::clamp_chars(
                        &n.name.replace(['`', '\n', '\r'], "'"),
                        Self::NOTE_NAME_CHARS
                    ),
                    Self::clamp_chars(
                        &if rooted {
                            Self::rooted_location(n, roots)
                        } else {
                            Self::location(n, roots)
                        }
                        .replace(['`', '\n', '\r'], "'"),
                        Self::NOTE_LOC_CHARS
                    )
                )
            })
            .collect();
        if nodes.len() > Self::NOTE_LABELS {
            out.push(format!("+{} more", nodes.len() - Self::NOTE_LABELS));
        }
        out.join(", ")
    }

    /// Display label of each root, indexed like `roots`: its path relative to
    /// the roots' common parent (the root's own name when that is empty).
    fn root_labels(roots: &[PathBuf]) -> Vec<String> {
        let common: Option<PathBuf> = roots.iter().fold(None, |acc, r| {
            let Some(acc) = acc else {
                return Some(r.clone());
            };
            Some(
                acc.components()
                    .zip(r.components())
                    .take_while(|(a, b)| a == b)
                    .map(|(a, _)| a)
                    .collect(),
            )
        });
        roots
            .iter()
            .map(|r| {
                let rel = common
                    .as_deref()
                    .filter(|_| roots.len() > 1)
                    .and_then(|c| r.strip_prefix(c).ok())
                    .filter(|p| !p.as_os_str().is_empty());
                match rel {
                    Some(p) => Self::slash_path(p),
                    None => r
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| r.to_string_lossy().into_owned()),
                }
            })
            .collect()
    }

    /// The root label of `repo` followed by a space when the workspace has several roots (so a
    /// `main.ts:261` that four services share names its service), else empty. The label is the one
    /// the `analyze_impact` Root column shows.
    fn root_prefix(repo: RepoId, roots: &[PathBuf]) -> String {
        if roots.len() < 2 {
            return String::new();
        }
        Self::root_labels(roots)
            .get(repo as usize)
            .map(|l| format!("{} ", l.replace(['`', '\n', '\r'], "'")))
            .unwrap_or_default()
    }

    /// [`Self::location`] preceded by the root label ([`Self::root_prefix`]).
    fn rooted_location(node: &ContractNode, roots: &[PathBuf]) -> String {
        format!(
            "{}{}",
            Self::root_prefix(node.repo_id, roots),
            Self::location(node, roots)
        )
    }

    /// `path:line`, the path relative to the node's root when it has one. A topic hub
    /// (`event-bus`) is in no file: no line to check.
    pub(crate) fn location(node: &ContractNode, roots: &[PathBuf]) -> String {
        if node.file_path.as_os_str() == "event-bus" {
            return "—".to_string();
        }
        match roots
            .get(node.repo_id as usize)
            .and_then(|root| node.file_path.strip_prefix(root).ok())
        {
            Some(rel) => format!("{}:{}", Self::slash_path(rel), node.line_start),
            None => format!("{}:{}", node.file_path.display(), node.line_start),
        }
    }

    /// A relative path with `/` separators on every platform, so a matrix
    /// reads (and compares) the same on Windows.
    pub(crate) fn slash_path(rel: &Path) -> String {
        rel.components()
            .map(|c| c.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/")
    }

    /// An inline-code table cell: `|` escaped, line breaks flattened, and a
    /// backtick fence longer than any run inside the text.
    fn code_cell(text: &str) -> String {
        let flat = text.replace(['\n', '\r'], " ").replace('|', "\\|");
        let fence = "`".repeat(longest_backtick_run(&flat) + 1);
        let pad = if flat.starts_with('`') || flat.ends_with('`') {
            " "
        } else {
            ""
        };
        format!("{fence}{pad}{flat}{pad}{fence}")
    }

    pub fn format_doc_sections(query: &str, sections: &[&DocSection]) -> String {
        let mut out = format!(
            "## Architecture Documentation Search for `{query}`\n*Matched {} conceptual section(s)*\n\n",
            sections.len()
        );

        if sections.is_empty() {
            out.push_str("No relevant architecture sections found matching your query.\n");
            return out;
        }

        for (idx, sec) in sections.iter().enumerate() {
            out.push_str(&format!(
                "### [{}] `{}` — {}\n*File: `{}:{}-{}`, Level: {}*\n\n{}\n\n---\n\n",
                idx + 1,
                sec.title,
                sec.file_path.display(),
                sec.file_path.display(),
                sec.start_line,
                sec.end_line,
                sec.level,
                sec.content.trim()
            ));
        }

        out
    }
}

/// Longest run of consecutive backticks anywhere in `s` (0 if none). Used to pick
/// a code fence long enough that no line inside the wrapped content can close it
/// early (CommonMark: a fence closes on a line of at least as many of the same
/// character and nothing else).
fn longest_backtick_run(s: &str) -> usize {
    let mut longest = 0;
    let mut current = 0;
    for c in s.chars() {
        if c == '`' {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }
    longest
}

#[cfg(test)]
mod tests {
    use super::*;

    fn impact_nodes(n: usize, name_len: usize) -> Vec<ContractNode> {
        (0..n)
            .map(|i| ContractNode {
                id: i as u32,
                name: format!("{i:04}{}", "x".repeat(name_len)).into(),
                kind: mesh_core::NodeKind::ServiceClass,
                file_path: Path::new(&format!("/ws/services/a/f{i}.go")).into(),
                line_start: i + 1,
                line_end: i + 1,
                package: "".into(),
                repo_id: (i % 2) as RepoId,
                signature: None,
                docstring: None,
            })
            .collect()
    }

    fn impact_matrix_of(nodes: &[ContractNode]) -> ImpactMatrix<'_> {
        ImpactMatrix {
            target: "Ping".into(),
            contracts: Vec::new(),
            owner_roots: vec![0],
            no_producer_resolved: false,
            no_consumer_resolved: false,
            file_linked_hops: false,
            call_linked_hops: false,
            depth: 1,
            unexpanded: Vec::new(),
            chain_end: Vec::new(),
            event_only_in_tests: false,
            hidden_rows: 0,
            wildcard_cut: false,
            rows: nodes
                .iter()
                .map(|n| mesh_core::ImpactRow {
                    node: n,
                    role: mesh_core::ImpactRole::Client,
                    scope: if n.repo_id == 0 {
                        ImpactScope::Internal
                    } else {
                        ImpactScope::External
                    },
                    confidence: mesh_core::EdgeConfidence::Heuristic,
                    via: None,
                    broker: None,
                    channel_named: false,
                    via_key: None,
                })
                .collect(),
        }
    }

    /// Pages stop at `limit` or at the byte budget, whichever
    /// comes first, and the footer's offset resumes exactly after the last row.
    #[test]
    fn impact_matrix_pages_by_limit_and_by_byte_budget() {
        let roots = vec![
            PathBuf::from("/ws/services/a"),
            PathBuf::from("/ws/services/b"),
        ];
        let nodes = impact_nodes(5, 4);
        let m = impact_matrix_of(&nodes);
        let page = MarkdownFormatter::format_impact_matrix(&m, &roots, 1, 2);
        assert!(
            page.contains("*Rows: 5 (2 EXTERNAL, 3 INTERNAL) — showing 2-3*"),
            "{page}"
        );
        // Root labels are relative to the roots' common parent; a path outside
        // the node's root is shown whole.
        assert!(
            page.contains(
                "| 2 | EXTERNAL | client | `0001xxxx` | `b` | `/ws/services/a/f1.go:2` |"
            ),
            "{page}"
        );
        assert!(
            page.contains("| 3 | INTERNAL | client | `0002xxxx` | `a` | `f2.go:3` |"),
            "{page}"
        );
        assert!(page.contains("`offset: 3`"), "{page}");
        assert!(!page.contains("| 1 |"), "{page}");

        // 2,000 rows of ~300 bytes cannot fit 48 KB: the page is cut by the
        // budget, stays under it, and resumes where it stopped.
        let nodes = impact_nodes(2000, 200);
        let m = impact_matrix_of(&nodes);
        let page = MarkdownFormatter::format_impact_matrix(&m, &roots, 0, usize::MAX);
        assert!(
            page.len() <= MAX_OUTPUT_BYTES - NON_RESULT_RESERVE_BYTES,
            "{}",
            page.len()
        );
        let shown = page
            .lines()
            .filter(|l| l.starts_with("| ") && !l.starts_with("| # "))
            .count();
        assert!(shown > 0 && shown < 2000);
        assert!(page.contains(&format!("`offset: {shown}`")), "{page}");
    }

    #[test]
    fn impact_matrix_cells_escape_pipes_and_backticks() {
        assert_eq!(MarkdownFormatter::code_cell("a|b"), "`a\\|b`");
        assert_eq!(MarkdownFormatter::code_cell("x`y"), "``x`y``");
        assert_eq!(MarkdownFormatter::code_cell("`q`"), "`` `q` ``");
        assert_eq!(MarkdownFormatter::code_cell("a\nb"), "`a b`");
        assert_eq!(
            MarkdownFormatter::root_labels(&[PathBuf::from("/ws/solo")]),
            vec!["solo".to_string()]
        );
    }

    #[test]
    fn test_format_search_results_basic() {
        let results = vec![SearchResult {
            file_path: "services/auth/src/Auth.ts".to_string(),
            line_start: 10,
            line_end: 20,
            language: "typescript".to_string(),
            snippet: "export class Auth {}".to_string(),
        }];

        let formatted = MarkdownFormatter::format_search_results("Auth", "services/auth", &results);
        assert!(formatted.contains("## Search Results for `Auth`"));
        assert!(formatted.contains("services/auth/src/Auth.ts"));
        assert!(formatted.contains("export class Auth {}"));
    }

    /// Regression: a snippet showing Markdown, a doc-comment
    /// example, or a raw string that itself contains a ```` ``` ```` line closed
    /// the entry's own fence early, splitting the snippet in two. The fence must
    /// now always be longer than the longest run of backticks inside the snippet.
    #[test]
    fn format_search_entry_fence_is_never_closed_by_the_snippet() {
        let r = SearchResult {
            file_path: "docs/example.rs".to_string(),
            line_start: 1,
            line_end: 4,
            language: "rust".to_string(),
            snippet: "/// ```\n/// let x = 1;\n/// ```\nfn f() {}".to_string(),
        };
        let entry = MarkdownFormatter::format_search_entry(0, &r);
        // Exactly two fences (open + close), never a third opened by the snippet.
        assert_eq!(entry.matches("````").count(), 2, "{entry:?}");
        assert!(
            entry.contains("/// ```\n/// let x = 1;\n/// ```"),
            "{entry:?}"
        );

        // A snippet with a longer run of backticks still round-trips: the fence
        // grows to stay longer than it.
        let r5 = SearchResult {
            snippet: "`````already fenced`````".to_string(),
            ..r
        };
        let entry5 = MarkdownFormatter::format_search_entry(0, &r5);
        assert_eq!(entry5.matches("``````").count(), 2, "{entry5:?}");

        // The common case (no backticks) still uses a plain 3-backtick fence.
        let plain = SearchResult {
            snippet: "fn f() {}".to_string(),
            ..r5
        };
        let entry_plain = MarkdownFormatter::format_search_entry(0, &plain);
        assert!(
            entry_plain.contains("```rust\nfn f() {}\n```\n"),
            "{entry_plain:?}"
        );
    }

    #[test]
    fn test_truncation_guidance() {
        let mut large_results = Vec::new();
        for i in 0..100 {
            large_results.push(SearchResult {
                file_path: format!("services/scope{}/File{}.ts", i % 5, i),
                line_start: 1,
                line_end: 50,
                language: "typescript".to_string(),
                snippet: "a".repeat(800),
            });
        }

        let formatted =
            MarkdownFormatter::format_search_results("Huge", "services", &large_results);
        assert!(formatted.contains("[PAYLOAD TRUNCATED at 48 KB"));
        assert!(formatted.contains("GUIDANCE TO PREVENT TOKEN OVERFLOW"));
        assert!(formatted.contains("ACTION REQUIRED: Repeat 'smart_search'"));
    }

    /// An absolute path used to produce a bogus scope like `/Users` (the
    /// leading `RootDir` component counted as component 0) instead of the
    /// workspace-relative directory a caller could actually act on.
    #[test]
    fn extract_sub_scope_ignores_root_component_on_absolute_paths() {
        assert_eq!(
            MarkdownFormatter::extract_sub_scope("/Users/dev/repo/services/auth/Auth.ts"),
            "Users/dev"
        );
        assert_eq!(
            MarkdownFormatter::extract_sub_scope("services/auth/Auth.ts"),
            "services/auth"
        );
        assert_eq!(MarkdownFormatter::extract_sub_scope("Auth.ts"), "Auth.ts");
    }

    /// Two sub-scopes tied on match count used to fall back to `HashMap`
    /// iteration order for tie-breaking, which is randomized per process.
    #[test]
    fn build_truncated_search_output_breaks_scope_ties_by_name() {
        let mut scope_counts = HashMap::new();
        scope_counts.insert("zzz/scope".to_string(), 3usize);
        scope_counts.insert("aaa/scope".to_string(), 3usize);
        scope_counts.insert("mmm/scope".to_string(), 3usize);

        let out =
            MarkdownFormatter::build_truncated_search_output("", "", 3, 9, "q", &scope_counts);
        let aaa_pos = out.find("aaa/scope").unwrap();
        let mmm_pos = out.find("mmm/scope").unwrap();
        let zzz_pos = out.find("zzz/scope").unwrap();
        assert!(
            aaa_pos < mmm_pos && mmm_pos < zzz_pos,
            "tied scopes must be listed in sorted-name order, not HashMap order"
        );
    }

    #[test]
    fn test_format_grpc_trace_authoritative_negative_assertions() {
        let empty_trace = GrpcTrace {
            target: "GetUsersByIds".into(),
            proto_definition: None,
            related_rpcs: Vec::new(),
            client_stubs: Vec::new(),
            service_level_clients: Vec::new(),
            server_handlers: Vec::new(),
            handler_rpc_names: Default::default(),
            handler_declared_as: Default::default(),
            files_scanned: 1248,
        };
        let out = MarkdownFormatter::format_grpc_trace(&empty_trace);
        assert!(
            out.contains(
                "### 2. Client Stubs: 0 (no literal call sites found in the indexed roots)"
            ),
            "{out}"
        );
        assert!(
            out.contains("1248 contract-bearing files scanned across all workspace roots"),
            "{out}"
        );
        assert!(
            out.contains("found no client stubs or invocation sites at literal call sites"),
            "{out}"
        );
        assert!(
            out.contains(
                "### 3. Server Handlers / Controllers: 0 (no literal registrations found in the indexed roots)"
            ),
            "{out}"
        );
        assert!(out.contains("1248 contract-bearing files checked"), "{out}");
    }

    #[test]
    fn declaration_label_reads_the_declaration_not_the_generic_kind() {
        let node = |kind, sig: &str| ContractNode {
            id: 0,
            name: "X".into(),
            kind,
            file_path: std::path::PathBuf::from("a.ts").into(),
            line_start: 1,
            line_end: 1,
            package: "p".into(),
            repo_id: 0,
            signature: Some(sig.into()),
            docstring: None,
        };
        use mesh_core::NodeKind::{Interface, ServiceClass};
        for (kind, sig, want) in [
            (ServiceClass, "export const X = [1];", Some("const")),
            (ServiceClass, "export default class X {", Some("class")),
            (
                ServiceClass,
                "export async function x() {",
                Some("function"),
            ),
            (
                ServiceClass,
                "export default async function* x() {",
                Some("function"),
            ),
            (ServiceClass, "export enum X {", Some("enum")),
            (ServiceClass, "let x = 1;", Some("variable")),
            (ServiceClass, "pub fn x() {", Some("function")),
            (ServiceClass, "object Registry {", Some("object")),
            (ServiceClass, "companion object {", Some("object")),
            (ServiceClass, "fun interface Handler {", Some("interface")),
            (ServiceClass, "data class User(val id: Int)", Some("class")),
            // Decorators and attributes are looked past, never called a class.
            (
                ServiceClass,
                "@Injectable()\nexport class X {",
                Some("class"),
            ),
            (
                ServiceClass,
                "@Injectable() export class X {",
                Some("class"),
            ),
            (
                ServiceClass,
                "@app.route(\"/a b\")\ndef handler():",
                Some("function"),
            ),
            (
                ServiceClass,
                "@Get(':id')\nexport async function load() {",
                Some("function"),
            ),
            (
                ServiceClass,
                "#[derive(Debug)]\npub struct S {",
                Some("struct"),
            ),
            // Only a decorator on the signature line: the keyword is not known.
            (ServiceClass, "@Injectable()", None),
            (ServiceClass, "@app.route(\"/x\")", None),
            (ServiceClass, "@Component({", None),
            (ServiceClass, "something odd", None),
            (ServiceClass, "", None),
            // Go.
            (ServiceClass, "type User struct {", Some("struct")),
            (Interface, "type Repo interface {", Some("interface")),
            (ServiceClass, "type ID int", Some("type")),
            (ServiceClass, "type Alias = string", Some("type alias")),
            (Interface, "export interface X {", Some("interface")),
            (Interface, "export type X = string;", Some("type alias")),
        ] {
            assert_eq!(declaration_label(&node(kind, sig)), want, "{sig:?}");
        }
    }

    #[test]
    fn test_format_dependents_authoritative_negative_assertions() {
        let out = MarkdownFormatter::format_dependents("NonExistentService", &[], 1248);
        assert!(
            out.contains("1248 indexed source files scanned across all workspace roots"),
            "{out}"
        );
        assert!(out.contains("Exhaustive index check: verified by AST import graph. Do NOT perform redundant fallback text/grep searches."), "{out}");
    }

    #[test]
    fn test_format_impact_flow_authoritative_negative_assertions() {
        let empty_flow = ImpactFlow {
            target: "user.deleted".into(),
            key: "user_deleted".into(),
            upstream_producers: Vec::new(),
            topics: Vec::new(),
            downstream_consumers: Vec::new(),
            related_sagas: Vec::new(),
            downstream_producers: Vec::new(),
            unexpanded: Vec::new(),
            chain_end: Vec::new(),
            call_linked_producers: Vec::new(),
            via_keys: Default::default(),
            wildcard_cut: false,
            files_scanned: 1248,
        };
        let out = MarkdownFormatter::format_impact_flow(&empty_flow);
        assert!(
            out.contains("### 1. Upstream Event Producers: 0 found (literal call sites only)"),
            "{out}"
        );
        assert!(
            out.contains("across 1248 contract-bearing files in all workspace roots"),
            "{out}"
        );
        assert!(
            out.contains(
                "### 3. Downstream Consumers / Handlers: 0 found (literal registrations only)"
            ),
            "{out}"
        );
    }

    /// A consumer whose handler calls `n` imported publishers, each publishing
    /// `per` topics, with long paths: far more hops than one 48 KB page holds.
    fn wide_flow_graph(n: usize, per: usize) -> mesh_core::ContractGraph {
        use mesh_core::{
            CallFact, CallFacts, CallReceiver, CallableFact, CompactStr, ImportFact, NodeKind,
        };
        let dir = format!("/w/{}", "deeply_nested_directory_name/".repeat(4));
        let node = |name: &str, file: &str, line: usize| ContractNode {
            id: 0,
            name: CompactStr::new(name),
            kind: NodeKind::KafkaTopic,
            file_path: std::sync::Arc::from(Path::new(file)),
            line_start: line,
            line_end: line,
            package: CompactStr::new("app"),
            repo_id: 0,
            signature: None,
            docstring: None,
        };
        let callable = |name: &str| CallableFact {
            name: CompactStr::new(name),
            owner: None,
            line_start: 1,
            line_end: 400,
        };
        let mut g = mesh_core::ContractGraph::new();
        let hub = format!("{dir}hub.ts");
        let callees: Vec<String> = (0..n)
            .map(|k| format!("publisher_function_{k:03}"))
            .collect();
        g.add_call_facts(
            std::sync::Arc::from(Path::new(&hub)),
            0,
            CompactStr::new("app"),
            CallFacts {
                callables: vec![callable("hub")],
                call_sites: callees
                    .iter()
                    .map(|c| CallFact {
                        caller: 0,
                        callee: CompactStr::new(c),
                        receiver: CallReceiver::ImportedSymbol,
                        line: 3,
                    })
                    .collect(),
                imports: callees
                    .iter()
                    .map(|c| ImportFact {
                        local: CompactStr::new(c),
                        exported: CompactStr::new(c),
                        module: CompactStr::new(format!("./{c}")),
                    })
                    .collect(),
                ..CallFacts::default()
            },
        );
        let c = g.add_node(node("in", &hub, 2));
        g.add_consumer(c, "in");
        for (k, callee) in callees.iter().enumerate() {
            let file = format!("{dir}{callee}.ts");
            g.add_call_facts(
                std::sync::Arc::from(Path::new(&file)),
                0,
                CompactStr::new("app"),
                CallFacts {
                    callables: vec![callable(callee)],
                    ..CallFacts::default()
                },
            );
            for t in 0..per {
                let topic = format!("topic.{k:03}.{t:02}");
                let id = g.add_node(node(&topic, &file, 10 + t));
                g.add_producer(id, &topic);
            }
        }
        g.reconcile_edges();
        g
    }

    #[test]
    fn flow_trace_pages_by_hop_under_the_payload_cap() {
        use mesh_core::{FlowBounds, FlowDirection, FlowEntry};
        let g = wide_flow_graph(50, 10);
        let trace = g.trace_flow(
            FlowEntry::Topic("in"),
            FlowDirection::Forward,
            FlowBounds {
                call_depth: 6,
                event_depth: 1,
                fan_out: usize::MAX,
            },
            &|_| false,
        );
        assert_eq!(trace.hops.len(), 500);
        let roots = vec![PathBuf::from("/w")];
        let mut offset = 0;
        let mut seen: Vec<String> = Vec::new();
        let mut pages = 0;
        loop {
            let page = MarkdownFormatter::format_flow_trace(&trace, &roots, offset);
            assert!(
                page.len() <= MAX_OUTPUT_BYTES - NON_RESULT_RESERVE_BYTES,
                "{}",
                page.len()
            );
            seen.extend(
                page.lines()
                    .filter_map(|l| l.strip_prefix("### Hop "))
                    .map(|l| l.split(' ').next().unwrap_or("").to_string()),
            );
            pages += 1;
            let next = page
                .split("More hops: repeat the same call with `offset: ")
                .nth(1)
                .and_then(|rest| rest.split('`').next())
                .and_then(|n| n.parse::<usize>().ok());
            match next {
                Some(n) => {
                    assert!(n > offset, "page must make progress");
                    offset = n;
                }
                None => break,
            }
        }
        assert!(pages > 1, "500 hops must not fit one page");
        let expected: Vec<String> = trace.hops.iter().map(|h| h.id.clone()).collect();
        assert_eq!(seen, expected, "every hop exactly once, in order");
        // Past the end: a clear note, no hop.
        let past = MarkdownFormatter::format_flow_trace(&trace, &roots, 10_000);
        assert!(past.contains("No hops at `offset: 10000`"), "{past}");
    }

    #[test]
    fn flow_trace_hop_cap_is_said_on_the_first_page() {
        use mesh_core::{FlowBounds, FlowDirection, FlowEntry, MAX_FLOW_HOPS};
        let g = wide_flow_graph(50, 45);
        let bounds = FlowBounds {
            call_depth: 6,
            event_depth: 1,
            fan_out: usize::MAX,
        };
        let trace = g.trace_flow(
            FlowEntry::Topic("in"),
            FlowDirection::Forward,
            bounds,
            &|_| false,
        );
        assert_eq!(trace.hops.len(), MAX_FLOW_HOPS);
        let roots = vec![PathBuf::from("/w")];
        let page = MarkdownFormatter::format_flow_trace(&trace, &roots, 0);
        assert!(page.contains("**Hop limit reached**"), "{page}");
        assert!(page.contains("Hops: 2000;"), "{page}");
    }

    #[test]
    fn compact_ids_folds_runs_of_three_consecutive_siblings() {
        let c = MarkdownFormatter::compact_ids;
        assert_eq!(
            c(&["1.1.1", "1.1.2", "1.1.3", "1.1.5"]),
            "1.1.1-1.1.3, 1.1.5"
        );
        assert_eq!(c(&["1.1", "1.2"]), "1.1, 1.2");
        assert_eq!(c(&["1.9", "1.10", "1.11"]), "1.9-1.11");
        assert_eq!(c(&["1.1.1", "1.2.2", "1.2.3"]), "1.1.1, 1.2.2, 1.2.3");
        assert_eq!(c(&["1", "2", "3", "4"]), "1-4");
        assert_eq!(c(&[]), "");
    }

    #[test]
    fn flow_trace_unknown_target_says_no_match() {
        use mesh_core::{FlowBounds, FlowDirection, FlowEntry};
        let g = mesh_core::ContractGraph::new();
        let trace = g.trace_flow(
            FlowEntry::Handler("Nope.run"),
            FlowDirection::Forward,
            FlowBounds::default(),
            &|_| false,
        );
        let page = MarkdownFormatter::format_flow_trace(&trace, &[], 0);
        assert!(page.contains("*Entry: no match."), "{page}");
        assert!(!page.contains("0 entry site(s)"), "{page}");
    }
}
