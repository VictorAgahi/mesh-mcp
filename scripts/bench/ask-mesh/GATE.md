# Gate 2 for the `ask_mesh` prototype (no agent). Frozen before the corpus measurement.

Queries (chosen without reading any MeshMCP output):
- every golden chain of `tests/golden/events/*.expected.yaml` whose entry is a topic, with its direction;
- for every corpus repo of `scripts/bench/eda/truth/` (independent scanner): the first 8 names, sorted,
  that have both a literal producer and a literal consumer, forward and reverse. `digital-restaurant`
  and `spring-cloud-stream-samples`, named by the plan, have none: their first 8 literal names of
  either role instead.

Pass only if all hold:
1. Size: every default answer (no `offset`, no `expand`) is at most 5,500 bytes (budget 5,000, plus
   the notes appended after rendering).
2. Nothing lost: every `path:line` of a step in all `trace_flow` pages (callee declaration and call
   site included) is in the union of all `ask_mesh` pages and `expand` answers.
3. Exact proof: every printed extract is the (trimmed, length-capped) content of the cited line,
   except lines shown as redacted or withheld, which are counted and read by hand.
4. Cuts announced: a sequence not on the default answer implies `PARTIAL`; unlisted copies imply
   `NOT listed`; a bound `trace_flow` reports implies `WALK CUT`.
5. Deterministic: two fresh processes give byte-identical answers to every query.
6. Canary secret absent (`crates/mesh-server/tests/ask_mesh.rs` and the module test); no
   credential-shaped string in any corpus answer.
7. No `unwrap` outside tests, no recursion in the renderer (2 MB stack), clippy clean.
8. Golden scorer unchanged: hash 16f39f5ca40f, twice.
9. No regression: median first-answer latency at most the `trace_flow` median + 50 ms; process RSS
   after the same queries at most +10 percent.

Reported but not gated (they decide whether step 3 is worth asking for): bytes of the default
answer against all `trace_flow` pages; share of sequences on the default answer; calls needed to get
everything; share of consume proofs whose line does not name the topic.
