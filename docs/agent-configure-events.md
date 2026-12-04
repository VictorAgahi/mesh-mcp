## Configure event extraction

Why this step exists: MeshMCP exists to answer questions that cross repositories and run through
asynchronous chains (who publishes this event, who consumes it, what happens next). Out of the box
it reads the common broker libraries. How THIS codebase publishes and consumes (an in-house bus, an
outbox helper, a decorator of its own) is something only you can learn, by reading it. You write
that down in the config (`.agents/mesh-mcp.toml`, or `mesh-mcp.toml` at the workspace root), and
`mesh-mcp coverage` measures the result. The measure is a regex scan of the source against the
graph, so it is a strong hint and not a proof: step 5 is how you check it.

1. **Find this codebase's own event API.** You may run step 2 once first, with no candidate row, to
   see the generic numbers and the unbound list; read them, then come back here and re-measure
   after the rows. The scan looks for generic verbs
   (`publish`, `emit`, `send`, `subscribe`...). A codebase usually has its own way to say
   "something happened" that no generic verb names: an enum or constant list of event names, a hook
   registry (`hooks.invoice_sent(...)`), a job or queue wrapper, a base handler class, an
   `emitDomain('x.created', ...)` helper. Search for it first (`rg` for the enum of names, for the
   function that fans out to a broker or a queue) and declare each way to call it as a candidate
   row, so the denominator is the real one:
   ```toml
   [[coverage.candidates]]
   regex = 'emitDomain\s*\('          # matched on source with comments and string contents blanked
   file_pattern = "*.{ts,tsx}"          # optional: a suffix or a path fragment ("Scoping by file" below)
   reason = "in-house domain event API"
   ```
   A candidate row adds candidates to the denominator (they can be bound by a graph site, and can
   take a nearer site from a built-in candidate) and is listed in the report with the number of
   candidates it added and how many are bound. A measure taken without this step can read
   95 % on the wrong denominator.
2. **Measure.** From the workspace root run `mesh-mcp coverage` (it reports on stderr; add `--json`
   for a machine readable report on stdout, `> report.json` to keep it, `--limit 200` for a longer
   list). It prints, per root, how many
   publish/consume-like call sites a broker-agnostic scan finds in the source (the candidates),
   how many of them the graph binds, how many of those edges are `exact` or `heuristic`, how many
   distinct topics they name, and the coverage. Then it lists the unbound candidates as
   `path:line  text`. Exit code 0 means coverage reached `--min` (default 0.90), 2 means it did
   not, 3 means nothing was measured ("0 candidates in the scanned roots"): then `roots` is wrong
   or the code is in a language the scan does not read, so fix that first. A root showing `n/a`
   has no candidate. A line "graph sites outside the candidate scan: N" is information, not an
   error. Each graph site binds at most one candidate, so four publish calls in a row with one
   recognised count as 1 of 4.
3. **Read the unbound candidates.** Open the files. For each one decide: is it a message site
   (publishes or consumes an event, a job, a task, a command) or not (an HTTP response `send`, a
   server `listen(port)`, an rxjs `subscribe`, a logger)? Group the real ones by idiom: the same
   helper, decorator or base class usually accounts for most of them.
4. **Write the idioms down** in the existing config (edit it; never regenerate it):
   - a helper that publishes (`outbox.createJob({ type: ... })`, `streamBus.publish(Streams.X, e)`),
     TypeScript or JavaScript: `[[engines.contracts.producer_calls]]` with `callee`, `arg` (the
     0-based index of the argument read), `topic_keys`, `queue_keys`. Every producer found this
     way is `heuristic`: the edge says "the config vouches for this helper", not "a known library";
   - anything else (a consumer decorator, a base class, a Go, Java, C#, Python or Rust wrapper):
     `[[engines.contracts.patterns]]` with `kind = "topic_producer"` or `"topic_consumer"`, a
     `regex` that captures the topic value in `target_group`, and a `file_pattern`. Producers and
     consumers of one event must yield the same key. Test every regex against real code with
     `rg -nU '<regex>' <root>` (`-U`: multiline, as the engine reads it) before adding it.
   - **How a pattern reads a file.** The regex of a `[[engines.contracts.patterns]]` runs over the
     WHOLE FILE as one text, not line by line, and on the raw source: a commented-out call and a call
     inside a string match too (a `[[coverage.candidates]]` row, in contrast, runs on the copy with
     comments and string contents blanked). So `^` and `$` match only the start and the end of the
     file unless the regex begins with `(?m)`, and `\s*` and a negated class (`[^)]*`) cross line
     breaks (`.` does not): a loose `[^)]*` can run into the next statement. A pattern also matches
     type declarations, not only calls: the union member `| { name: Events.A; payload: number }` has
     the same shape as the object a call passes and becomes a false producer of `A`. The regex engine
     has no look-around, so exclude by anchoring on what only a call has (the callee in front of
     the argument):
     ```toml
     [[engines.contracts.patterns]]
     name = "named-event"
     kind = "topic_producer"
     file_pattern = "src/"                       # a path fragment, see "Scoping by file" below
     regex = '''(?m)^\s*bus\.publish\(\{\s*name:\s*Events\.(\w+)'''
     ```
     TOML quoting: a single-quoted string (`'...'`) is literal and cannot contain a `'`. A regex with
     a quote class such as `['"]` goes in a triple-single-quoted string, as above:
     `regex = '''publish\(\s*['"]([^'"]+)['"]'''`. In a double-quoted string every backslash must be
     doubled.
   - **Scoping by file.** `file_pattern` is not a path glob. Every rule kind
     (`[[engines.contracts.patterns]]`, `[[coverage.candidates]]`, `[[coverage.ignore_rule]]`, and the
     "matches no indexed file" warning of `mesh-mcp doctor` and `coverage`) reads it the same way: a
     comma list or one level of braces gives alternatives, and each alternative loses a leading `*`.
     - An alternative with a `/` (`orders/`, `src/orders/a.ts`) is a substring of the absolute path.
     - Any other is a suffix of the file name only: `*.ts` and `.ts` select `a.ts` but neither `a.tsx`
       nor `/srv/charts/x.py`; a bare name (`worker.ts`) selects a file named so or ending so
       (`workflow.worker.ts`), and never a directory that merely contains the text (`worker` alone
       selects nothing in `/w/worker/a.ts`; write `worker/`).
     - A `*` inside an alternative is literal (`src/orders/*.ts` selects nothing, and the warning says
       so). Scope by directory with a path fragment (`orders/`), and let the regex carry the language.
     - `[[coverage.ignore]]` takes the exact printed `path` and `line`, no pattern.
     - `[[engines.calls.mark]]` has a real glob, `path`, matched at any depth under the root (`src/*.ts`
       also selects `other/src/a.ts`; `*` stays in one directory, `**` crosses). Step 7.
     - `[[engines.calls.dispatch]]` and `producer_calls` have no path selector: narrow them by the
       names they match (callee, receiver, class).
   - a queue reached through a handle, where the call site carries no name
     (`this.reportQueue = createQueue({ name: 'report-jobs' })`, later `this.reportQueue.add(...)`):
     the regex cannot capture the topic, so give the pattern a fixed `topic` instead of a
     `target_group`. Every match of the regex is then that topic; `topic` cannot be empty and
     cannot be combined with a `target_group` other than 1. Write the consumer the same way, or
     capture the same name.
     ```toml
     [[engines.contracts.patterns]]
     name = "report-queue-add"
     kind = "topic_producer"
     file_pattern = "*.ts"
     regex = '\breportQueue\.add\('
     topic = "report-jobs"

     [[engines.contracts.patterns]]
     name = "report-worker"
     kind = "topic_consumer"
     file_pattern = "*.ts"
     regex = 'new ReportWorker\('
     topic = "report-jobs"
     ```
   - a Celery task registered under an explicit name (`@app.task(name="billing.send_invoice")` on
     `def send_invoice`). The consumer is keyed on the explicit name (`billing.send_invoice`); the
     producer `send_invoice.delay(...)` is keyed on the identifier written before `.delay`
     (`send_invoice`), the engine never maps one to the other, so the two never meet (the coverage
     scan still counts the `.delay` line as bound: only a `trace_flow` shows the cut). A task
     without `name=` is keyed on its function name on both sides and needs nothing. For an
     explicitly named task add one producer pattern with a fixed `topic` equal to the explicit
     name (`name=` must be a string literal; a dynamic name is not read):
     ```toml
     [[engines.contracts.patterns]]
     name = "send-invoice-delay"
     kind = "topic_producer"
     file_pattern = ".py"
     regex = '\bsend_invoice\.(?:delay|apply_async)\('
     topic = "billing.send_invoice"
     ```
     The built-in producer keyed on `send_invoice` stays in the graph, unmatched by any consumer.
   - a consumer pattern that matches on a decorator line (`@OnX({ name: 'topic' })`). In TypeScript
     the match is attached to the method or arrow-function field the decorator decorates (Python
     already does this), so `trace_flow` shows "in `Class.method`" and follows that method's calls,
     and `analyze_impact` names it in the `Via` column. A decorator on a top-level class is attached to no
     method (on a class declared inside a function, to that function): put the pattern on the
     method; marking the handler (step 7) makes it an entry for traces but does not attach the class-line site. A handler that publishes
     nothing is still named in `analyze_impact`, but `trace_flow` keeps the same-file guess for it.
     A decorated TypeScript callable's printed location is its first decorator line.
   - a candidate you have read and judged not to be a message site:
     ```toml
     [[coverage.ignore]]
     path = "services/api/src/health.ts"   # as `mesh-mcp coverage` prints it
     line = 42
     text = "res.send(status);"             # the line as printed: the entry is stale if it changes
     reason = "http response send, not a message"
     ```
     Paths print relative to the workspace root, and absolute when a root lies outside it; write
     them exactly as printed. Ignored candidates leave the denominator but are always printed with
     their reason, and the TOTAL line shows the raw coverage before the ignores. An entry whose line
     moved or changed is reported stale and ignores nothing. Do not use this to reach the number,
     only for sites that are truly not messages.
   - a whole class of candidates that are not message sites (a logger, a metrics client): a rule on
     the printed text, not one entry per line. Never write per-line entries by script.
     ```toml
     [[coverage.ignore_rule]]
     regex = '^(?:logger|metrics)\.'      # tested on the text exactly as printed, see below
     file_pattern = "*.ts"                # optional: a suffix, see "Scoping by file"
     reason = "logging and metrics calls"
     ```
     What the regex is tested against: the candidate text, which is the source line trimmed, with its
     secrets taken out BEFORE it is cut to 100 characters (a longer line ends with `...`, so never
     anchor a rule on its tail). A word that looks like a credential, and a string literal that is
     one, print as `[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]`, and the rule sees that marker, not
     the real text: a regex written against the token matches nothing. Write the rule around the
     text that stays and match the marker itself, for the line
     `bus.publish(name, '[REDACTED_SECRET: USE_ENV_OR_LOCAL_FALLBACK]');`:
     `regex = '''^bus\.publish\(\w+, .\[REDACTED_SECRET[^\]]*\]'''`. A per-line entry's `text` goes
     through the same masking, so it may be copied as printed or written from the source.
     **An ignore also removes the candidates the graph already binds**: a removed candidate leaves
     both the numerator and the denominator, so coverage can FALL (2 of 4 bound is 50 %; a rule
     that removes the two bound ones leaves 0 of 2, 0 %). Check every rule with numbers: run
     `mesh-mcp coverage` before and after and compare `bound` and `distinct topics` (they must not
     drop), the `N removed by rule` line, and the raw figure in `coverage X % (raw Y % before N
     ignored of M)`. A rule that lowers `bound` is too wide: narrow it.
     The report prints `N removed by rule: <reason>` for each rule. When the ignores (entries and
     rules together) remove more than 30 % of the candidates, the report opens with a loud line,
     "N of M candidates ignored: the number below rests on them; raw coverage X %", and `--json`
     carries both numbers. Quote the raw coverage in `mesh-coverage.md` too.
   - tests: the graph indexes test files but the scan skips them, so a test call is never a
     candidate. Do not ignore test code; exclude it from the index with `exclude_patterns` in
     `[workspace]` when it should not be in the graph either. `exclude_patterns` REPLACES the
     default list: start from the default list below and append, or you drop `.env*`, `*.pem`,
     `*.key`, `id_rsa*` and `secrets/` and index secret files. `coverage` and `doctor` warn when they
     are missing. The default list (checked against the code by a test):
     ```toml
     exclude_patterns = [
       "**/.env*", "**/secrets/**", "**/*.pem", "**/*.key", "**/id_rsa*", "**/id_ed25519*",
       "**/id_ecdsa*", "**/.npmrc", "**/.pypirc", "**/.dockercfg", "**/.docker/**", "**/.kube/**",
       "**/*.jks", "**/*.p12", "**/*.pfx", "**/*.keystore",
       "**/node_modules/**", "**/target/**", "**/build/**", "**/.venv/**", "**/.git/**",
     ]
     ```
     Only the default list lets a `.env.example` template through (it is read for the topic names
     it documents); an explicit `**/.env*` is read as `.env*` and excludes templates too.
5. **Re-run `mesh-mcp coverage`** and repeat from step 3 until coverage is at least 0.90, or until
   what remains cannot be expressed in the config language (a topic built at runtime, a broker
   behind a registry, a language without a pattern hook for it). Then, before declaring success,
   check what you bound: take a few of the bound topic names (`analyze_impact` on an event you
   know, or `mesh-mcp graph --format json`) and confirm they are real event names, not a receiver,
   a variable or a class name. The report warns when one topic key is shared by more than 5 bound
   sites ("topic X binds 12 sites: check the pattern's target group"): that is often a pattern
   that captured the wrong group, but an event published from many places is legitimate: check the
   sites, do not silence the warning. The report also warns about any `file_pattern` (contract
   pattern, candidate row, ignore rule) that matches no indexed file; `mesh-mcp doctor` says the
   same. Fix the pattern: it does nothing. The gate stays on bound over candidates, not on `exact` edges:
   `producer_calls` edges are always `heuristic`, so gating on `exact` alone would make that
   config unusable. Coverage of sites is not coverage of chains: also run one `trace_flow` from a known entry point
   (an HTTP route, a mutation, a job) towards its effects, and say in `mesh-coverage.md` whether it
   connects. A high number with a chain that stops at the first hop is not a working setup.
   `trace_flow` on a callable (`Class.method`) finds nothing until that callable lies on a
   resolved entry-to-publish path: it only looks among the callables the engine kept (the ones
   on such a path) and then among exact declaration names. If the method starts a chain, declare it
   as an entry first (`[[engines.calls.mark]]`, step 7), re-index, and trace again; if it is still
   not found, no resolved path leads from it to a publish, and the cut is a step 6 problem.
   If `trace_flow` on a route answers `Entry: no match` and the page names up to three routes that
   match once the first segment of yours is removed, the service likely adds a global prefix
   (`setGlobalPrefix('api')`) or a NestJS URI version (`enableVersioning({ type: VersioningType.URI
   })`, `/v1/...`) that the source never states. Set `http_prefix = "/v1"` (or `/api/v1`) under
   `[workspace]`, or one per root in `[workspace.http_prefixes]`: the route is then matched with or
   without the prefix, and printed as declared. MeshMCP does not detect these from source; the
   hint is shown only while the root has no prefix configured. Do not
   stop at a number you have not re-measured after your last edit.
6. **Connect the chains.** Sites bound is not a chain connected: run `trace_flow` from
   a known entry (a route, a handler, a job) and read where the chain stops. The usual cuts are a
   call on a local or a parameter (`registry = get_registry(); registry.order_closed(event)`: the
   receiver has no declared type, so no edge is guessed) and a dynamic dispatch (`getattr(hook,
   name)(event)` over registered hooks). Declare the shape; the engine follows it and every hop it
   creates is printed `[declared: <your reason>]`, never `exact`, and counted in the footer
   ("N hop(s) through config-declared dispatch"). Four forms, each with a required `reason`.
   **Which forms work in which language.** The calls layer has facts for Python, TypeScript and
   JavaScript, Java and Go files only, never for test files (nor for generated files in Python, Java
   and Go). A C#, Rust, PHP
   or other file has none: a dispatch or mark rule matches nothing there (`mesh-mcp doctor` says
   so), nothing in this step can connect it, and `mesh-coverage.md` must say that chain is not
   expressible. A rule only links classes and callables of the same language.

   | form | Python | TypeScript, JavaScript | Java, Go |
   |---|---|---|---|
   | receiver (`receiver` + `to`) | yes | NO | NO |
   | fan-out (`caller` + `Base+.{caller}`) | yes | yes | yes (heritage: Java `extends` / `implements`; Go embedded types, and interface method sets only for an interface used as a struct field's type, at most 64 implementers) |
   | table (`caller` + `to`) | yes | yes | yes |
   | argument (`callee` + `arg`) | yes | yes | NO |
   | marks (step 7) | yes | yes | yes |

   TypeScript and JavaScript record only `this.m()`, `this.field.m()` through a field whose type is
   declared (a typed field, a constructor parameter property, `inject(T)`), and `f()` of an imported or
   same-file function. A call on a local, a parameter or any other object (`const svc = getService();
   svc.run()`, `registry.fire(x)` on an imported `registry`) is not recorded, so a receiver rule has
   no call site to resolve and matches nothing, and the chain stops there. What a TypeScript user
   does instead: (1) the argument form, when the call names its target in an argument
   (`bus.fire(Events.ORDER_PAID, o)`): it reads the call by its callee name, on any receiver, even
   an unknown one; its target method must be spelled exactly as the lowercased last segment of the
   argument (`ORDER_PAID` gives `order_paid`), so a camelCase handler cannot be reached this way;
   (2) the table form with the narrowest globs (`caller = "OrdersController.*"`, `to =
   "OrdersService.*"`), reading the extra hops it adds; (3) the fan-out form for a base class and
   its subclasses; (4) a mark (step 7) to name the entry or the effect, and an honest line in
   `mesh-coverage.md` for the rest. Java and Go: fan-out, table and marks only.
   ```toml
   # PYTHON ONLY: a call `registry.<m>(..)` on a local or parameter named `registry` reaches HookRegistry.<m>
   [[engines.calls.dispatch]]
   receiver = "registry"
   to = "HookRegistry.{callee}"
   reason = "handlers reach the hook registry through a local"

   # (any call-fact language) each HookRegistry method reaches the same-named method of every
   # subclass of BaseHook, transitively (the dispatch is a getattr loop over registered hooks)
   [[engines.calls.dispatch]]
   caller = "HookRegistry.*"
   to = "BaseHook+.{caller}"
   reason = "the registry runs every registered hook by name"

   # (Python and TypeScript) the precise form for a helper that picks its target from an argument: at each call site whose
   # callee matches `callee`, the CALLER of that site reaches `Handlers.<m>`, `<m>` being the
   # lowercased last segment of each dotted identifier in positional argument `arg` (1-based):
   # `fire_event(registry, Events.ORDER_PAID, order)` reaches `Handlers.on_order_paid`, and
   # `fire_event(registry, [Events.ORDER_PAID, Events.ORDER_CLOSED], order)` reaches both
   [[engines.calls.dispatch]]
   callee = "fire_event*"
   arg = 2
   to = "Handlers.on_{arg}"
   reason = "fire_event picks the handler from its second argument"

   # (any call-fact language) every callable matching `caller` reaches every method matching `to`
   [[engines.calls.dispatch]]
   caller = "fire_*"
   to = "Handlers.on_*"
   reason = "events table"
   ```
   **The `+` in `to`.** `BaseHook+.{caller}` means every transitive subclass of `BaseHook` (the base
   itself excluded). It is read only in the `to` of a `caller` rule (the fan-out): with
   `caller = "HookRegistry.*"` it links `HookRegistry.order_closed` to `MailHook.order_closed` and
   `SmsHook.order_closed` (a subclass of a subclass included), the same method name in each. In a
   receiver or argument rule a `+` makes the rule invalid (`mesh-mcp doctor` says it is not read).
   Forget it, writing `to = "BaseHook.{caller}"`, and the rule compiles as the table form, which looks
   for a method literally named `caller`: zero edges, and `doctor` lists the rule as matched nothing.
   Naming a method instead (`to = "BaseHook.order_closed"`) is also the table form and reaches that
   one class only: the hop lands on the base method, never on the subclass methods. The receiver and
   argument forms reach the class they name, not its subclasses: when the receiver holds a base
   class, add a fan-out rule behind it, as above.
   Prefer the `callee` + `arg` form whenever the code names the target in an argument. The table
   form over-approximates: it links every callable matching `caller` to every target, so a helper
   `fire_event(registry, Events.ORDER_PAID, order)` called from 25 places makes all 25 callers look
   like entries of every event (16 of 25 declared entries of one reverse trace were wrong for that
   reason alone). Use the table form only when no argument names the target, with the narrowest globs
   you can, and read the extra hops it adds. The argument form reads Python and TypeScript call
   sites; a broad `callee` glob (`*`) keeps every file holding a matching call site out of pruning,
   which costs memory on a large workspace: keep the glob as narrow as the helper's name allows;
   `{arg}` may carry a prefix or suffix (`Handlers.on_{arg}`) and `to` must hold it once. The
   argument must be a dotted identifier (`Events.ORDER_PAID`) or a list or tuple literal of them; a
   string literal, a call, a bare variable, a keyword argument (`event=Events.X`) or a position after
   a `*args` (Python) or `...args` (TypeScript) spread gives no edge and is counted ("call site(s) of a `callee` + `arg` rule name no
   target", in `trace_flow` and `mesh-mcp doctor`). The class and method come from your `to`, so the
   method names must match the lowercased constant (`ORDER_PAID` gives `order_paid`). A class name is looked up by name among the workspace classes of
   the same language. A method passed as a value is the same form: with `callee = "run_hook"`,
   `arg = 1` and `to = "HookRegistry.{arg}"`, the call `run_hook(registry.on_paid, x)` makes its caller
   reach `HookRegistry.on_paid` (the last segment of the dotted argument, lowercased). Only a receiver rule marks homonym classes `ambiguous` (all kept); the fan-out
   and table forms match classes by name and keep every class of that name without marking it. The
   fan-out and table forms have no call site, so their hops print without an `at <line>`. A receiver
   rule (Python only) also reads a name imported out of a module (`from app.hooks import registry`),
   not only a local or a parameter. Limits: 64 rules are read (the rest are ignored) and a rule declares at most
   20,000 edges (the rest are dropped); both are said in `trace_flow` ("some declared hops are
   missing") and in `mesh-mcp doctor`. Re-run
   `trace_flow` after each rule and keep the rule only if the new hops are real (read them).
   `mesh-mcp doctor` lists the rules, the ones it cannot read and the ones that matched nothing.
   A callable a declared hop reaches is kept even when it publishes nothing, as long as an entry
   reaches the caller of that hop: it shows in forward traces as a leaf
   `[declared sink: <your reason>, publishes nothing statically resolved]` (the hop is the project's
   claim, and "publishes nothing statically resolved" is not "does nothing"). A rule whose callers no
   entry reaches adds nothing to a trace. Give the leaf your own name with a `sink` mark (step 7) when
   the reason is not enough; the mark's label wins. A leaf takes a `fan_out` slot like any callee: a
   broad table rule with more targets than `fan_out` can push a publishing target out of a trace
   (the trace says its fan-out bound was hit), so keep table globs narrow. A target that is also
   marked `role = "entry"` and publishes nothing is not shown as a leaf (known limit).
   **What you cannot declare (yet).** Each of these has no form today; the symptom is what you will
   see, and what to do is the same every time: do not spend the budget on a rule that cannot match,
   say it in a comment above the rule you did write (or in `mesh-coverage.md`) and grep for the
   targets by hand.
   - A method passed as a value when the class is NOT fixed (`bus.on("paid", self.handle)` where
     `self` is any of several classes), or whose name is camelCase (`registry.onPaid`: the argument
     form lowercases the name, so `to` would look for `onpaid`): the chain stops at the helper that
     receives it. With a fixed class and a snake_case name it IS expressible, see the argument form.
   - `cls.m()` and `super().m()` dispatch: the receiver is not a name a rule can state, so the hop
     from the caller to the subclass override is missing.
   - A callback table filled at runtime (`handlers.onMessage = ...; handlers[kind](msg)`): the
     lookup is by a variable, so no site names a target and no hop leaves the dispatching function.
   - A registry keyed by a class (`ofType(handler.event)`): the key is a type, not a method name;
     the trace stops at the registry and the handlers are listed nowhere.
   - A keyword or string-literal argument for the argument form (`fire_event(event="order_paid")`,
     `fire_event(registry, "order_paid", o)`): no target is read; the site is counted ("call site(s)
     of a `callee` + `arg` rule name no target") and no hop is declared.
   - Java, Go and C# for the argument form: the extractor records the arguments of Python and
     TypeScript call sites only, so such a rule matches nothing there (`doctor` says it matched
     nothing).
   Invented names above: write the names of the codebase you are reading, and only what you saw in
   its code. Calls on locals are recorded for Python only (and only for a receiver name a rule
   states); the same gate would extend to the other languages one extractor at a time.
7. **Declare entry points and effects** (Python, TypeScript, JavaScript, Java and Go: the languages
   with call facts, step 6; a mark on any other file matches nothing). The calls layer keeps only the callables
   on a path from an entry (a consumer, an HTTP route, a gRPC method, a schedule) to a publish.
   Two shapes fall out: an entry no parser knows (a job or action framework: `class CloseOrder(BaseAction):
   def run(self): ...`, a command, a hook), whose chain is pruned because nothing starts it, and a
   leaf that publishes nothing (a workflow step's `execute()` reached from a worker), which is the
   effect the user asks about but is pruned too (a callable that a `[[engines.calls.dispatch]]` rule
   reaches is kept without a mark; a `sink` mark is how you name it). Run `trace_flow` from a publish you know
   (`direction: reverse`) and from a worker, see which one is missing, then declare it. Every
   selector you give must match; at least one is required; `reason` and `label` are required:
   ```toml
   # every `run` of a subclass of BaseAction starts a chain; it is printed under its class name
   [[engines.calls.mark]]
   role = "entry"
   label = "action"
   reason = "jobs run through BaseAction.run"
   extends = "BaseAction"        # transitive subclasses, the base itself excluded; written as in `class X(BaseAction)`
   method = "run"                # glob on the method name (the callable needs an owner class)
   display = "{owner}"           # or "{owner}.{method}" (the default name); `trace_flow` accepts it

   # a workflow step is the effect: kept as a terminal like a publish
   [[engines.calls.mark]]
   role = "sink"
   label = "step"
   reason = "a workflow step is the effect, it publishes nothing"
   path = "jobs/steps/**"        # glob on the path, matched at any depth under the root; `*` stays in one directory, `**` crosses; comma lists and one level of braces
   method = "execute"
   ```
   `extends` also finds the subclasses of a base that lives OUTSIDE the workspace (a framework's
   `BaseCommand`): it reads the base name as written in the subclass heritage, so spell it exactly
   so; a homonym base defined in another repo seeds too. With `display`, the callable is addressed
   by that name only (`trace_flow CloseOrder`, not `CloseOrder.run`), and two marked methods of one
   class share it.
   `name` is a glob on the callable name (`Owner.name` when the glob holds a dot) and also selects free
   functions. Answers print `[declared entry: <label>]` or `[declared sink: <label>]` on the step, and a
   reverse `trace_flow` from a publish lists the declared entries that reach it, a forward one from
   an entry lists the declared sinks it reaches. A mark is your assertion, not something the parser
   saw: the path to it is still resolved from the code (and says how), so a mark does not connect
   anything on its own; combine it with a `[[engines.calls.dispatch]]` rule when the path itself is
   dynamic. Keep the selectors narrow (`extends` plus `method`, or a directory plus a method): a rule
   that selects most callables floods the answers. Limits: 64 rules are read (the rest are ignored) and
   a rule marks at most 20,000 callables (the rest are dropped); both are said in `trace_flow` and in
   `mesh-mcp doctor`, which also lists the rules that matched nothing. Invented names above: write the
   names of the codebase you are reading, and only what you saw in its code.
8. **Write `.agents/mesh-coverage.md`**: the final `mesh-mcp coverage` totals per root, the date,
   BOTH numbers of the TOTAL line (the coverage and the raw coverage before ignores, with the
   ignored count), the raw coverage of each root, the result of the `trace_flow` check, the remaining unbound candidates (`path:line`), and for each group of them why
   it is left (not a message site, dynamic topic, not expressible). Tell the user plainly. Below
   0.90 the setup is not trustworthy: answers about events in this workspace are partial, and you
   must say so instead of reporting success.

Limits you should know: the scan is a regex over source with comments and string contents
blanked, for JavaScript, TypeScript, C#, Go, Rust, Java and Python only; `file_pattern` takes
`*.ts`, one level of braces (`*.{ts,tsx}`) and comma lists (`*.ts,*.tsx`) and is a suffix or a path
fragment, not a glob (step 4, "Scoping by file"), whitespace trimmed,
empty alternatives dropped, nested braces refused at load; a candidate and a graph
site can pair only when they are in the same file at most 3 lines apart, nearest first, so two
message calls within 3 lines of each other compete for one site; test files, generated files and
files over the indexer's size, line or binary caps are not scanned (the report says how many).
