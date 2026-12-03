# Event-driven analysis: known limits and ticket candidates

Source of the numbers: `scripts/bench/eda/` (cold ground truth of 16 public repositories, pinned SHAs; run
`p9base-T20-depth24` = 9.0.0 candidate after T19 and T20, default config, no recipes). The truth is a regex scan validated
by hand per repository (`scripts/bench/eda/notes/<repo>.md`), so a "lost" site is a site a regex found and mesh-mcp did not:
check the anchor before opening a ticket. Counts are production producer/consumer sites; a bound or a miss never means
"nobody publishes it" (see `docs/mcp-tools.md`, "not statically resolved").

How to reproduce one row: `python3 scripts/bench/eda/compare.py --binary <mesh-mcp> --label x <repo>`; the `lost` list of
`results/x/<repo>.json` holds the sites. How to try a regex recipe: put `[[engines.contracts.patterns]]` rows in
`scripts/bench/eda/recipes/<repo>.toml` and add `--recipes scripts/bench/eda/recipes`.

## Overall (no recipes)

| Broker (truth label) | Found / truth | Note |
| :-- | --: | :-- |
| nestcqrs | 7/9 | class-name keys |
| masstransit | 1/3 | |
| redis | 1/3 | |
| rabbit | 4/30 | Go wrappers, eShop |
| kafka | 4/66 | Java template name, Kafka Streams, Debezium demos |
| tram, scs, axon, mediatr, eshopbus, dapr, wolverine, inproc, smallrye, outbox, debezium | 0 | see below |

With a regex recipe (`recipes/ftgo-application.toml`): ftgo 0 -> 34 of 50 sites; eventuate-customers-and-orders 0 -> 1 of 2.

## Fixed in 9.0.0 by this work

| ID | Limit | Fix |
| :-- | :-- | :-- |
| L00 | Files deeper than 10 levels under a root were never read and `doctor` said "0 not indexed" (ftgo 457 -> 506 files, eventuate 83 -> 191, kubernetes 30,527 -> 31,255) | T20: `[workspace] crawl_max_depth`, default 24, range 1..=64, `doctor` warns when directories are cut at the limit |
| L01 | Java Kafka producer through a template variable not named `kafkaTemplate` (sample-spring-kafka-microservices: 6 of 10 truth sites found after the fix, 2 before; kafka overall 4/66 -> 9/66; the 4 still lost are Kafka Streams, L02) | T21: the receiver is resolved by declared type (`KafkaTemplate`, `KafkaOperations`, `ReactiveKafkaProducerTemplate`, `KafkaProducer`), any variable name; the scorer loses one false positive (BillingSaga) |
| L-T23 | `${KEY:default}` topics behaved differently by broker: Kafka kept a plain-shaped default as a weak name (so `${k:hunter2-prod}` reached the graph), the JVM, Go and Python brokers stripped it | T23: one rule, `[engines.contracts] placeholder_defaults = "strip"` (default) or `"keep"`; 0 topic-position defaults in 16 public repos, no recall at stake |
| L06 | Axon: `@EventHandler`, `@CommandHandler`, `apply(...)`, gateways (class-name events, no string topics) | T27 (#150): 237/237 on digital-restaurant, its only corpus repository; read as in-process channels named by the message class (`docs/parser-support.md` 3.14) |
| L18 | Spring lifecycle events (`ApplicationStartedEvent`, `ApplicationReadyEvent`, `ContextRefreshedEvent`...) read as consumers (spring-petclinic-microservices, OtterJet) | Dropped by simple name in `inproc_java.rs` (`LIFECYCLE`); user-defined events keep their topic; 2 false extras gone, 0 lost |
| L19 | Python: `send("stock@made.com", ...)` read as a producer (cosmicpython-code) | A generic `send` / `publish` needs a broker library import in the file, and a name containing `@` (outside a URL) is never a topic; 1 false extra gone, 0 lost |

## Open limits

Columns: lost = truth sites not found, anchor = one site to open (`repo:path:line`), recipe = what a regex recipe achieved
(`measured` = in the benchmark, `not tried` = no recipe written yet), size = rough estimate for a ticket.

| ID | Idiom | Lost | Anchor | Today | Recipe | Proposed ticket | Size |
| :-- | :-- | --: | :-- | :-- | :-- | :-- | :-- |
| L02 | Kafka Streams, what the reader (T30) leaves: topic names injected by MicroProfile / Quarkus `@ConfigProperty` (17 sites), names built at runtime (`args[0]`, concatenation, `Pattern`: 6 sites) | 23 of the 29 Streams truth sites (6 found: debezium-examples 2 of 25, sample-spring-kafka-microservices 4 of 4; kafka over the 30 repositories 26/103) | debezium-examples:auditlog/log-enricher/src/main/java/io/debezium/demos/auditing/enricher/TopologyProducer.java:45 | `StreamsBuilder.stream` / `table` / `globalTable`, `KStream.to` / `through` read (`docs/parser-support.md`, 3.17) | not tried | read `@ConfigProperty(name=..)` as a `${key}` placeholder, in the Streams and Kafka readers | S |
| L03 | Eventuate Tram: channels behind constants (`XChannels.COMMAND_CHANNEL`), `forAggregateType`, `@EventuateCommandHandler`, annotation proxies | 52 | ftgo-application:ftgo-accounting-service/.../AccountingEventConsumer.java:18 | not read | measured: ftgo 34/50, eventuate 1/2 (`recipes/*.toml`, relies on naming conventions) | Tram reader with Java constant resolution across files | L |
| L04 | Tram handlers registered by method reference (`onEvent(X.class, this::handler)`) | n/a (chains) | ftgo-application:ftgo-order-service/.../OrderEventConsumer.java:22 | chain ends at the consumer | none | resolve `this::method` handler references in the call resolver | M |
| L05 | Spring Cloud Stream, what the reader (T28) leaves: composed or routing functions the regex truth counts per bean, several beans with no definition in the repository, `@Input` / `@Output` declarations, `output().send` on an application-defined binding interface, `getStreamBridge().send`, the `sendto.destination` header | 25 of 143 (118 read, run T28) | spring-cloud-stream-samples:routing-samples/message-routing-callback/.../MessageRoutingApplication.java:75 | read per module (`docs/parser-support.md` 3.15); unbound beans are counted | not needed | legacy channel sends and parent-POM dependencies, if a corpus needs them | S |
| L07 | Custom in-house bus with typed events (eShop `IEventBus.AddSubscription<T,H>`, `PublishAsync(evt)`; modular-monolith-with-ddd `IEventsBus.Publish(new X(..))`, which stays unread because the receiver type names no library and a `Publish` on an in-house interface has no sound general rule; its `AddDomainEvent` producers are read since ticket 81) | 37 | eShop:src/Basket.API/Extensions/Extensions.cs:19; src/Catalog.API/Apis/CatalogApi.cs:399 | not read | earlier probe: 2 regex, 13/14 topics linked (not in this run) | typed-event bus reader with data flow from the `new XIntegrationEvent` to the publish call | L |
| L08 | MassTransit: `AddConsumers(assembly)`, `IPublishEndpoint.Publish(var)` (type from a variable) | 2 | run-aspnetcore-microservices:.../CheckoutBasketHandler.cs:41 | partly read | not tried | data flow from the constructed message to `Publish` | M |
| L09 | Wolverine (`PublishToPrimaryExchange<T>`, `ListenToPrimaryExchange<T>`, `Handle(T, Envelope)`) | 14 | food-delivery-microservices:.../Products/WolverineExtensions.cs:11 | not read | not tried | Wolverine reader (declaration surface only: transport is in a closed package) | S-M |
| L10 | Dapr in every language: SDK subscribe/publish, `/dapr/subscribe` route, declarative `kind: Subscription` YAML, outbox topic, Kafka bindings | 21 | dapr-samples:batch-file-processing/batchProcessor/routes/subscribe.js:11 | not read | not tried | Dapr reader (publish/subscribe calls and declarative YAML) | M |
| L11 | In-process buses, what is left. C#: MediatR is read since 9.0 (T29, `docs/parser-support.md` 3.16: 21 of 59 sites labelled `mediatr`, run T29; 15/16 eShop, 4/5 run-aspnetcore, 2/3 held-out CleanArchitecture). Of the others, 25 are the `Mediator` source generator (food-delivery, another library), 10 are booking-microservices `AddDomainEvent` calls whose events implement `Griffin.Core.Event.IDomainEvent` in projects that reference no MediatR (no `.csproj` or props of the repository names it and it declares no notification handler, so the repository fallback of ticket 81 stays off, 0 lost / 0 new; one bound `INotificationHandler<E>` added there would bind all 10, since no manifest of the repository names MediatR), 2 are publishing loops over a `foreach` item (no class to read), 1 is held-out (not opened). C# read-model projectors (`*Projector` classes with `When(E)` methods) are read since ticket 83 (MMDDD Payments, 17 event types; any `When(T)` parameter type is taken, any `.Apply(` call skips the class); Marten and EventStore projections (`Apply(E)`, `Project(E, ..)`) are not. Hand-made Python buses (`EVENT_HANDLERS`) are not read. Read since 9.0 (T4, 3.5): Spring `@EventListener` / `publishEvent`, NestJS `@OnEvent`, EventEmitter2, NestJS CQRS | 38 + 12 | food-delivery-microservices:.../Events/Domain/ProductCreated.cs:85; cosmicpython-code:src/allocation/domain/model.py:20 | the `Mediator` library and the Python bus are not read | not tried | a `Mediator` (source generator) reader on the same rules, the Python bus; events count as topics (user decision 2026-11-30) | S-M |
| L12 | Go RabbitMQ in-house wrappers (generic producer/consumer interfaces, exchange/queue constants, type-derived names) | 24 | go-coffeeshop:cmd/barista/main.go:71; go-food-delivery-microservices (AddProducer/AddConsumer) | not read | not tried | wrapper declaration patterns (`[[engines.contracts.patterns]]`) plus constant resolution in Go | M |
| L13 | Debezium outbox, SmallRye Reactive Messaging, Pulsar, Kinesis, Camel endpoints | 30 | debezium-examples:.../outbox/order/service/OrderService.java:48; .../PulsarProducer.java:72 | not read | not tried | one reader per framework, SmallRye first (channel -> config topic join) | M each |
| L14 | NestJS events raised by `this.apply(new X)` inside aggregate models | 2 | nest-cqrs-example:src/heroes/models/hero.model.ts:12 | partly read | not needed | read `apply(new X)` in aggregate classes as producers | S |
| L15 | Redis pub/sub with a variable channel; `bus.handle(cmd)` with a variable | 2 | cosmicpython-code:src/allocation/adapters/redis_eventpublisher.py:16 | not read | not tried | variable-channel resolution through same-file constants | S |
| L17 | Kafka producer wrapper classes with a custom type (`KafkaMessageSender kafkaSender`): read by variable name before T21, not read since | n/a (no truth site in the 16 repos) | none in the corpus (reported by the T21 worker) | not read | not tried | recognise project wrapper types by a declared pattern or by a `KafkaTemplate` field inside the wrapper | S |
| L16 | Topic names behind constants of another file, env vars or runtime-built strings (any language; a same-file constant or field of a Java Kafka call is read since ticket 72) | cross-cutting | eventuate-customers-and-orders:.../CustomerServiceProxy.java:16 (`CHANNEL`) | reported as unresolved | n/a | cross-file constant resolution for Java/C#/Go (TS has it) | L |

Mesh-side precision defects found by the benchmark (sites mesh-mcp reports that the truth does not contain):

| ID | Defect | Count | Anchor | Today | Recipe | Proposed ticket | Size |
| :-- | :-- | --: | :-- | :-- | :-- | :-- | :-- |
| L20 | One site reported under several names (not exact duplicates: the `${spring.application.sagaqueue}` of four modules' `AMQPMessageSourceConfiguration.java:21`, each module's own `application.yml` giving a different value, was linked to every module's value) | 0 (extra) | digital-restaurant:.../configuration/AMQPMessageSourceConfiguration.java:21 (12 rows for 3 names) | fixed by ticket 63 (placeholder scope): a site reads its own application's value. Measured on 2026-12-02 with the binary of 42813e4, which already holds the fix: 0 exact duplicate (file, line, role, name) rows among the 242 sites, one queue name per module | n/a | none: a dedupe by (file, line, role, name) would not have helped, the rows differed by name | done |
| L21 | NestJS `queryBus.execute(new GetHeroesQuery())` and `@QueryHandler`: read as events on purpose (T4 records queries with commands and events, `docs/parser-support.md` 3.5); the benchmark truth leaves queries out because they are request/response | 0 (extra) | nest-cqrs-example:src/heroes/heroes.controller.ts:22 | reported as producer/consumer `getheroesquery` | n/a | decision: keep queries as topics (user: all event-related things count as topics) and make the truth include them | S |
| L22 | Python: a generic `send` / `publish` on a producer built in a sibling module, in a file that imports no broker library (`from app.events import publisher`), is no longer read (gate added with L19) | 0 (none in the 54-repo corpus) | n/a | not read | n/a | cross-file receiver resolution if a field report shows one | S |
| L23 | Python import gate (L19 fix): misses `try: import kafka` and `if X: import kafka` on one line, `import<tab>kafka`, `x = 1; import kafka`, a backslash-continued `from \` / `kafka import P`; a backslash continuation inside a string, or a multi-line 3.12 f-string expression, shifts the scanner state and an unclosed `"""` then hides the rest of the file (silent producer loss, rare); a non-broker `m.send("smtp://u:pw@mail")` in a file without broker import counts as a refused credential topic | 0 in the corpus | none | n/a | n/a | track statements instead of lines, resync the scanner at a line that starts a statement | S |

## Notes for ticket writers

- Verify a row on the anchor first: the truth marks names behind constants as null on purpose, so counts under L03, L12 and
  L16 overlap.
- "Not tried" recipes are not a promise that a regex cannot do it: the benchmark has recipes for two repositories only.
  Writing the missing ones is the cheapest way to size a reader ticket, because a regex that works says what the native
  reader must produce.
- A new reader changes extraction output: bump `SCHEMA_VERSION`, add hand-written fixtures with negative decoys, and rerun
  `compare.py --baseline results/<previous-label> --fail-on-loss` to prove nothing already found was lost.
