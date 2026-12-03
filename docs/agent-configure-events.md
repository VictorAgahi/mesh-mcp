## Configure event extraction

Why this step exists: MeshMCP exists to answer questions that cross repositories and run through
asynchronous chains (who publishes this event, who consumes it, what happens next). Out of the box
it reads the common broker libraries. How THIS codebase publishes and consumes (an in-house bus, an
outbox helper, a decorator of its own) is something only you can learn, by reading it. You write
that down in the config (`.agents/mesh-mcp.toml`, or `mesh-mcp.toml` at the workspace root), and
`mesh-mcp coverage` measures the result. The measure is a regex scan of the source against the
graph, so it is a strong hint and not a proof: step 4 is how you check it.

1. **Measure.** From the workspace root run `mesh-mcp coverage` (add `--json` for a machine
   readable report, `--limit 200` for a longer list). It prints, per root, how many
   publish/consume-like call sites a broker-agnostic scan finds in the source (the candidates),
   how many of them the graph binds, how many of those edges are `exact` or `heuristic`, how many
   distinct topics they name, and the coverage. Then it lists the unbound candidates as
   `path:line  text`. Exit code 0 means coverage reached `--min` (default 0.90), 2 means it did
   not, 3 means nothing was measured ("0 candidates in the scanned roots"): then `roots` is wrong
   or the code is in a language the scan does not read, so fix that first. A root showing `n/a`
   has no candidate. A line "graph sites outside the candidate scan: N" is information, not an
   error. Each graph site binds at most one candidate, so four publish calls in a row with one
   recognised count as 1 of 4.
2. **Read the unbound candidates.** Open the files. For each one decide: is it a message site
   (publishes or consumes an event, a job, a task, a command) or not (an HTTP response `send`, a
   server `listen(port)`, an rxjs `subscribe`, a logger)? Group the real ones by idiom: the same
   helper, decorator or base class usually accounts for most of them.
3. **Write the idioms down** in the existing config (edit it; never regenerate it):
   - a helper that publishes (`outbox.createJob({ type: ... })`, `streamBus.publish(Streams.X, e)`),
     TypeScript or JavaScript: `[[engines.contracts.producer_calls]]` with `callee`, `arg` (the
     0-based index of the argument read), `topic_keys`, `queue_keys`. Every producer found this
     way is `heuristic`: the edge says "the config vouches for this helper", not "a known library";
   - anything else (a consumer decorator, a base class, a Go, Java, C#, Python or Rust wrapper):
     `[[engines.contracts.patterns]]` with `kind = "topic_producer"` or `"topic_consumer"`, a
     `regex` that captures the topic value in `target_group`, and a `file_pattern`. Producers and
     consumers of one event must yield the same key. Test every regex against real lines with
     `rg -n '<regex>' <root>` before adding it.
   - a candidate you have read and judged not to be a message site:
     ```toml
     [[coverage.ignore]]
     path = "services/api/src/health.ts"   # as `mesh-mcp coverage` prints it (relative to the workspace root)
     line = 42
     text = "res.send(status);"             # the line as printed: the entry is stale if it changes
     reason = "http response send, not a message"
     ```
     Ignored candidates leave the denominator but are always printed with their reason, and the
     TOTAL line shows the raw coverage before the ignores. An entry whose line moved or changed is
     reported stale and ignores nothing. Do not use this to reach the number, only for sites that
     are truly not messages.
4. **Re-run `mesh-mcp coverage`** and repeat from step 2 until coverage is at least 0.90, or until
   what remains cannot be expressed in the config language (a topic built at runtime, a broker
   behind a registry, a language without a pattern hook for it). Then, before declaring success,
   check what you bound: take a few of the bound topic names (`analyze_impact` on an event you
   know, or `mesh-mcp graph --format json`) and confirm they are real event names, not a receiver,
   a variable or a class name. The report warns when one topic key is shared by more than 5 bound
   sites ("topic X binds 12 sites: check the pattern's target group"): that is a pattern that
   captured the wrong group. The gate stays on bound over candidates, not on `exact` edges:
   `producer_calls` edges are always `heuristic`, so gating on `exact` alone would make that
   config unusable. Do not stop at a number you have not re-measured after your last edit.
5. **Write `.agents/mesh-coverage.md`**: the final `mesh-mcp coverage` totals per root, the date,
   BOTH numbers of the TOTAL line (the coverage and the raw coverage before ignores, with the
   ignored count), the remaining unbound candidates (`path:line`), and for each group of them why
   it is left (not a message site, dynamic topic, not expressible). Tell the user plainly. Below
   0.90 the setup is not trustworthy: answers about events in this workspace are partial, and you
   must say so instead of reporting success.

Limits you should know: the scan is a regex over source with comments and string contents
blanked, for JavaScript, TypeScript, C#, Go, Rust, Java and Python only; a candidate and a graph
site can pair only when they are in the same file at most 3 lines apart, nearest first, so two
message calls within 3 lines of each other compete for one site; test files, generated files and
files over the indexer's size, line or binary caps are not scanned (the report says how many).
