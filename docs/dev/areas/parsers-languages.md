# Area: parsers-languages (extraction per language)

Code: `crates/mesh-parsers/src/languages/**` plus `decapitate.rs`, `markdown.rs`, `guard.rs`. Tests: `crates/mesh-parsers/tests/*.rs` (20 binaries).

## Key files (lines)
- `languages/mod.rs` 3140: dispatch, shared extraction types, `FileIndex`.
- `languages/typescript.rs` 4438, `js_frameworks/{messaging,scope,http}.rs` 1431 / 1397 / 892: TS and JS stack.
- `languages/{go,go_brokers,java,jvm_brokers,python,py_brokers,cs_brokers,sql,proto,rust_lang}.rs`: 900-1950 each.
- `languages/payload.rs` 1449: payload type extraction. `decapitate.rs` 1368: body stripping. `markdown.rs` 2435.
- Rust files with a line over 1 KB are not indexed by `AstGuard`: use `rg`/`Read` for those, not `make symbols`.

## Commands (dev profile, never --release)
- One binary: `make t CRATE=mesh-parsers TEST=java_typed_producers FILTER=<name>`; whole crate: `make t CRATE=mesh-parsers TEST=all`.
- Unit tests of the crate: `make t CRATE=mesh-parsers TEST=lib`. Changed files only: `make affected`.
- Before a big file: `make symbols Q=<fn or type>`.
- Mutation (3-5 per ticket): flip the gate or the literal the new rule depends on, e.g.
  `make mutate FILE=crates/mesh-parsers/src/languages/java.rs SED='s/is_producer_call/!is_producer_call/' CRATE=mesh-parsers TEST=java_typed_producers`.

## Invariants (CLAUDE.md)
- Bounded parsing: file <= 384 KB, line <= 1,024 bytes, nesting <= 64, index timeout `INDEX_PARSE_TIMEOUT_MICROS`; a parse failure is a counted `parse_failed`, never an empty file.
- No unwrap, no stdout, deterministic (sorted) output, iterative walks (2 MB stack), per-file site caps.
- Secrets: placeholder defaults and credential-shaped names never reach a name, topic or payload field.

## Declared dispatch receivers (T93)
Python records `CallReceiver::Local(name)` (`py_calls.rs`) only for a name that is the `receiver` of an `[[engines.calls.dispatch]]` rule (`ExtractConfig::call_receivers`); with no rule the facts are unchanged. A from-imported object a rule names is `Local` (the rule wins over the module reading); `import name` stays `Namespace`. Other languages record no local receivers: extending the gate means one extractor at a time, with the same names-from-config input.

## Declared dispatch arguments (T95)
Python and TypeScript read positional arguments only for call sites whose callee matches a `callee` rule (`ExtractConfig::call_arg_callees`, an `ArgGate`; `call_support::read_call_args`). A matching callee nothing else resolves is recorded as `CallReceiver::ArgOnly`. Only the method names derived by `mesh_core::arg_method_names` are stored (`CallFacts::call_args`), and a site is kept per distinct argument. A keyword or a spread at or before the position makes it unreadable (empty text). With no rule, extraction and the cache JSON are unchanged. Java, Go and C# record nothing.

## Constructed receivers (T104b)
Python records `CallReceiver::Constructed(Cls)` for `Cls(..).m()` and `CallReceiver::ConstructedLocal(Cls)` for `x.m()` where `x = Cls(..)` is the only binding of `x` in the whole callable (`py_calls.rs`: `bind_locals` plus imports, nested `def`/`class`, `global`/`nonlocal` and `match` captures; a binding after the call or a comprehension target cancels it, and a site shared by several variables goes if any is rebound). `Cls` is a capitalised from-imported (non-stdlib) name or a class of the file, and not shadowed in the caller; `mod.Cls()` is not read. The resolver (`calls.rs`, rule `constructed`) looks `Cls` up as a type and takes `find_method(Cls, m)`: its own or an inherited method, never a subclass override (no `dispatch`); the local form is capped at `heuristic`. `prune_unused` keeps the class import.

## Django signals (T104d)
`py_signals.rs` is read by both `python.rs` (nodes) and `py_calls.rs` (`CallFacts::entry_refs`), so they agree on the line of a site: the row of the `connect` / `send` token. Gate: an import from `django`, a receiver that names a signal (a Django built-in, a name imported from `django` or a `signals` module, or assigned `Signal()` in the file) and the exact shape (`@receiver(sig, sender=M)`, `X.send(sender=..)` / `send_robust`, `X.connect(h)` with one positional receiver and only Django's keywords). The topic is the signal's last name segment, `sender=` goes in the node signature only; every site is `Broker::InProc`. A `connect(h)` is a consumer node at its own line, anchored by the derive (`calls.rs`, `ref_sites`) on what `h` resolves to (from-import, module attribute, function of the file), never on the registering function: `enclosing_callable` returns `None` for such a site (decided from the stored `entry_refs` at the node's line and signal, so also off every entry -> producer path; two registrations of one signal on a line anchor nothing), an unresolved `h` (`CallReceiver::ArgOnly`) anchors nothing, and a handler resolved exactly owns the site (no heuristic cap). Model signals have no producer in user code and none is invented.

## Traps seen here
- Decorator-only matches (`@task`) need an import or scope gate; a same-name local shadows the client.
- Dynamic or placeholder topics go to the unresolved class: null name, never a guess.
- Extraction output change => bump `SCHEMA_VERSION` (`crates/mesh-core/src/index_cache.rs`) once; merge p9/base and re-bump if another PR did first.
- Expected values in tests are literals; every rule has a negative decoy; a rule with no test is not allowed.
- Scorer regression for any extraction change: `make verify TARGET=<name> EXPECT=<sha12 of the base>` (base: ALL tp 305 fp 2 fn 13, chains 34/38).

## Fixtures
Hand-written inline in the test files (`tempfile` dirs). Golden ground truth: `tests/golden/events/*.expected.yaml`. Bench truth: `scripts/bench/eda/truth/`.
