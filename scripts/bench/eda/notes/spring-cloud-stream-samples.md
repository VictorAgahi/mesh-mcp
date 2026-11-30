# spring-cloud-stream-samples (functional + legacy Spring Cloud Stream, ~25 sample apps, Java + 15 Kotlin)

Pinned 2ff11688. Patterns file: `patterns_java.py` (java rows + cfg rows). Checked 2026-11-30.

## Idioms found
- Functional model (almost everything): `@Bean Supplier<T> x()`, `@Bean Consumer<T> x()`, `@Bean Function<I,O> x()`, `BiFunction<KStream,KTable,KStream>` (Kafka Streams binder); 2 Kotlin forms
  (`fun uppercase(): (String) -> String`, `fun javaFunction(): Function<String,String>`). No literal topic in code; binding names are `<bean>-in-<n>` / `<bean>-out-<n>` and the destination is in
  `application.yml|properties` (`spring.cloud.stream.bindings.<name>.destination`). Composition names (`uppercase|echo-in-0`) exist.
- Config shapes: nested yaml (`bindings: x-in-0: destination: v`), flat yaml (`spring.cloud.stream.bindings.x-in-0:` + `destination:`), dotted single line
  (`process-in-0.destination: words`, properties), legacy default bindings (`input.destination` / `bindings.input.destination=`), plus Kafka-binder-only blocks.
- Imperative send: `StreamBridge.send("supplier-out-0", payload)` (`bridge.send`, `streamBridge.send`, `getStreamBridge().send`) where the literal is a BINDING name, not a destination;
  `MessageBuilder...setHeader("spring.cloud.stream.sendto.destination", "dataOut")` (literal destination).
- Plain Spring Kafka next to the binder: `@KafkaListener(topics="batch-out")`, `template.send("batch-in", ...)` (variable `template`), `kafkaTemplate.setDefaultTopic("functionRouter-in-0")`.
- Legacy annotation model (kafka-e2e-kotlin-sample): `@EnableBinding(Source::class|Processor)`, `@Input("order")`, `@Output("output")`, `@StreamListener`, `@SendTo("output")`, `source.output().send(...)`.

## Final numbers (prod / test)
- producers 74 prod, 25 test
- consumers 70 prod, 11 test
- bindings 129 prod (cfg rows: 107 key-form + 5 dotted + 2 legacy + 8 legacykey + 7 `setDefaultTopic`), 5 test
- dynamic (null-name) prod sites: 130 (fn beans)
- Reading note: a Function bean emits 2 sites (consumer + producer rows `java.scs.fn.function.in|out`), a Consumer 1, a Supplier 1. The matching destination names are only in the cfg rows (role binding, direction in the pattern id: `cfg.scs.in.*` / `cfg.scs.out.*`).
- 13 of the 122 cfg `binding` sites have a null name: key lines (`x-in-0:`, `input:`/`output:`) of kafka-binder-specific sections (`consumer:`/`producer:` children, no destination). They are noise, not destinations; they never affect the producer/consumer totals.
- 8 sites under `kafka-e2e-kotlin-sample/*/src/main/kotlin/kafka/e2e/...` are flagged TEST by the scanner because the Kotlin PACKAGE directory is named `e2e` (in `TEST_DIRS`). They are production code (`@Input`, `@Output`, `@SendTo`, `@StreamListener`, `source.output().send`). Needs a fix in `scan_truth.py` (not edited here).

## Precision
25 opened (random, seed 7), 25 correct, 0 wrong. A second pass over 30 other random sites (seed 21), looking at non-cfg rows: Producers/MessageRoutingApplication template sends (null name, correct).

## Recall check
Method A (beans): independent python pass over every file containing `@Bean`, listing each line that contains `Function|BiFunction|Consumer|BiConsumer|Supplier<`: 0 real beans missed (1 hit is a method parameter, `CouchbaseConsumerConfiguration.java:46`).
Method B (config): independent scan for every non-comment `destination:`/`destination=` line in yaml/properties: 110, scanner covers 109 with a literal name.
Method C (code): rg for `StreamBridge|@EnableBinding|@StreamListener|@Input|@Output|@SendTo|KafkaTemplate|KafkaListener|RabbitTemplate|.to("|.stream("|ProducerRecord|MessageChannel|setHeader("spring.cloud.stream.sendto`.
Misses found by the first pass and fixed: `template.send(...)` (variable not named kafkaTemplate), `bridge.send(...)`, composition keys `uppercase|echo-in-0`, `sendto.destination` header, `.output().send`, `@SendTo`, dotted `process-in-0.destination`.
Remaining misses:
- `kafka-e2e-kotlin-sample/shipping-service/src/main/resources/application.yml:33` `order:` custom-named binding (not `input`/`output`/`-in-`/`-out-`): the destination line `order` is only visible through `@Input("order")`.
- `function-based-stream-app-samples/image-thumbnail-samples/image-thumbnail-stream-sample/image-thumbnail-processor/.../ThumbnailProcessor.java:30` (a class implementing `Function`, registered by `@Bean ThumbnailProcessor thumbnailProcessor()`): bean whose return type is a custom class.
- `testing-samples/testing-demo/.../JdbcSink.java:42` `IntegrationFlow` (Spring Integration) and `InventoryCountUpdateEventUpdater implements BiFunction` (helper inside a topology): not bindings.
- No Kafka Streams `.to("...")` in main sources of this repo (verified by rg): topics are config-only.

## Blind spots
- Binding name -> destination mapping is not joined (regex is per file): the function bean site has no name, the cfg site has no bean.
- Bindings with no `destination:` use the binding name as destination (Spring default) and have no literal anywhere.
- `StreamBridge.send("x-out-0")` carries a binding name, not a topic.
- Kafka Streams binder multi-output (`KStream[]` -> `process-out-0..2`) counts as one bean site, N cfg sites.

## Anchors
- multi-functions-samples/multi-functions-kafka/src/main/java/demo/MultipleFunctionsApplication.java:54 producer (Supplier, null)
- multi-functions-samples/multi-functions-kafka/src/main/resources/application.yml:9 binding `test1` (`cfg.scs.in.key`)
- kafka-batch-sample/src/main/java/com/example/demo/KafkaBatchSampleApplication.java:54 producer `batch-in` (`template.send`)
- multi-binder-samples/multi-binder-dynamic-destinations/src/main/java/multibinder/MultibinderDynamicDestinationApplication.java:42 producer `first-out-0` (StreamBridge)
- kafka-streams-samples/kafka-streams-word-count/src/main/java/kafka/streams/word/count/KafkaStreamsWordCountApplication.java:50 consumer (Function<KStream,KStream>, null)
