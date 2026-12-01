This workspace is indexed by MeshMCP (MCP server `mesh-mcp`). For a question that spans several
repositories, start from the graph, then check what matters with your usual read and search tools:

- who imports or uses a package, module or symbol → `find_dependents`
- events: who publishes, which topics, queues or streams, which consumers → `analyze_impact`
- gRPC: server handlers, client call sites, `.proto` changes → `analyze_grpc`
- an event flow end to end (handler -> calls -> publish -> next consumers, or reverse) → `trace_flow`
- the same event flow in one short answer, repeated hops printed once, each step with its file:line and the source line (events only, not routes or handlers) → `ask_mesh`
- where the event graph looks wrong (published never consumed, consumed never published, cycles, fan-out) → `event_anomalies`
- the event graph as an AsyncAPI 3.0 document, or the declared AsyncAPI file against the code → `export_asyncapi`

Every row carries a `path:line`: a verifiable starting point, not an answer to take on trust. Rows
marked `heuristic` or `ambiguous` deserve a check.

For an exact identifier (an enum value, a class name), plain text search is still the right tool.

In Claude Code these tools load on demand: `ToolSearch` with
`select:mcp__mesh-mcp__find_dependents,mcp__mesh-mcp__analyze_impact,mcp__mesh-mcp__analyze_grpc,mcp__mesh-mcp__trace_flow,mcp__mesh-mcp__ask_mesh`.
