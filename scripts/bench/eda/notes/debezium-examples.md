# debezium-examples (polyglot demo collection, ~60 demos; java part by this note)

Pinned f19d9d4c. Patterns file: `patterns_java.py` (java rows + cfg rows). Python/JS/Go demos belong to the other groups. Checked 2026-11-30.

## Idioms found (java)
- Debezium outbox (Quarkus extension): producers write by CDI `Event<ExportedEvent<?, ?>>.fire(X.of(...))`
  (`outbox/order-service` `OrderService`, `saga/*` `CreditEventHandler`, `PaymentEventHandler`, `SagaBase`). Event types are classes
  `implements ExportedEvent<String, JsonNode>`; the routing key is `getAggregateType()` returning a literal (`Order`, `Customer`, `credit-approval`, `payment`);
  the topic is derived by the outbox router (`<aggregateType>.events`), not written in code.
- SmallRye Reactive Messaging (Quarkus): `@Incoming("channel")`, `@Channel("c") Emitter<String>` + `emitter.send(...)`; channel -> topic in
  `application.properties` `mp.messaging.incoming.<channel>.topic=<topic>` (`outbox/shipment-service`, `saga/*`, `distributed-caching`, `auditlog`).
- Kafka Streams (plain `StreamsBuilder` and Quarkus): `builder.stream(var)`, `builder.<K,V>stream(var)`, `builder.table(...)`, `builder.globalTable(var)`, `.to(var, Produced...)`;
  topics are config-driven (`@ConfigProperty`, `quarkus.kafka-streams.topics=${...}`), so almost all names are null.
- Thorntail / CDI Kafka extension: `@Consumer(topics = "dbserver1_inventory_Hike_json", groupId = ...)` (end-to-end-demo, graphql).
- Debezium embedded engine (`DebeziumEngine.create(...).notifying(...)`: quarkus-native, cache-invalidation, kinesis, apache-pulsar, engine-wasm) and the
  Debezium Quarkus extension (`@Capturing(destination="...")`, `@Observes SnapshotEvent|DebeziumNotification|ConnectorStartedEvent`).
- Fan-out sinks fed by the engine: Pulsar (`client.newProducer(Schema.STRING).topic(uri)`), Kinesis (`new PutRecordRequest()`).
- Stream processors: Flink (`KafkaSource...setTopics("..")`, `KafkaSink...setTopic("..")`), Spark (`ConsumerStrategies.Subscribe(topic, params)`), Vert.x `KafkaConsumer.create(...).subscribe(config)`.

## Final numbers (java group; prod / test)
- producers 22 prod (10 Kafka Streams `.to`, 7 outbox `.fire`, 2 Flink sink, 1 Pulsar, 1 Kinesis, 1 SmallRye emitter), 0 test
- consumers 46 prod (15 Kafka Streams source, 12 Debezium engine/capturing/observes, 8 `@Incoming`, 5 Flink source, 3 `@Consumer`, 2 Spark, 1 Vert.x), 1 test (testcontainers `subscribe("dbserver1.todo.todo")`)
- bindings 18 prod (11 `mp.messaging.*.topic`, 6 `getAggregateType`, 1 `@Channel`)
- dynamic (null-name) prod sites: 46 (almost all Kafka Streams and engine sites)
- 7 `ts.amqp.consume` rabbit sites in `end-to-end-demo/debezium-hiking-demo/src/main/webapp/js/lib/angular.js` belong to the ts/py group and are FALSE POSITIVES (AngularJS parser `this.consume(')')`, vendored library). They are not counted above.

## Precision
34 java/cfg sites opened (random, seeds 5 and earlier), 34 correct, 0 wrong. All 7 angular.js sites wrong (other group's row, see above).

## Recall check
Method: rg over java for `KafkaConsumer|KafkaProducer|StreamsBuilder|ProducerRecord|@Incoming|@Outgoing|@Channel|@Consumer(|@Capturing|DebeziumEngine|fire(|setTopic|Subscribe|newProducer|PutRecord|from("|@Observes|ChangeConsumer|StreamNameMapper|NotificationChannel|SignalChannelReader`.
The original truth had 1 site in all of this repo (a `.to(` literal) and 7 angular.js FPs. First pass of the new rows found everything in the list except:
`builder.<K,V>stream(var)` (explicit type args) and `.to(` / `.table(` with the argument on the next line: fixed in `java.kafka.streams.source|sink`.
Re-check: 0 misses for the idioms above. Remaining misses (not modeled on purpose):
- `http-signaling-notification/.../HttpNotificationChannel.java:24` and `HttpSignalChannel.java:27` (Debezium SPI `NotificationChannel`/`SignalChannelReader`: custom channels, no topic).
- `debezium-server-name-mapper/.../PrefixingNameMapper.java:15` (`StreamNameMapper` SPI).
- `camel-component/qa-camel/.../QaDatabaseUserNotifier.java:111` and `camel-kafka-connect/coap-server/.../CoapServer.java:16`: Camel routes `from("debezium-postgres:...")` / `from("coap:...")`; only broker schemes (kafka:, rabbitmq:, jms:, ...) are modeled, none exist here.
- `quarkus.kafka-streams.topics=${a},${b}` (auditlog, cloudevents, distributed-caching, kstreams-live-update, postgres-toast): placeholders, not literals.
- Kafka Connect SMTs (`ExpandJsonSmt`, `MnistToCsv`): transforms, not producers or consumers.
- docker-compose / `register-*.json` connector configs (the actual Debezium producers into Kafka) are not scanned (json/compose not in the scanner's language set).

## Blind spots
- The topic behind an outbox event is derived at runtime by the router (`Order.events`); only the aggregate type literal is visible.
- `@Incoming("orders")` is a channel name, not a topic; the topic is in the cfg row (`mp.messaging.incoming.orders.topic`). Name equality between code and cfg is by channel only, via the key text (not stored).
- Debezium connectors themselves (source side) live in json/compose/yaml connector configs.

## Anchors
- outbox/shipment-service/src/main/java/io/debezium/examples/outbox/shipment/facade/KafkaEventConsumer.java:42 consumer (smallrye) `orders`
- outbox/order-service/src/main/java/io/debezium/examples/outbox/order/service/OrderService.java:48 producer (outbox, null name)
- kstreams/poc-ddd-aggregates/src/main/java/io/debezium/examples/aggregation/StreamingAggregatesDDD.java:109 producer `final_ddd_aggregates`
- end-to-end-demo/debezium-thorntail-demo/src/main/java/com/example/dbzdemo/SysoutChangeEventHandler.java:31 consumer `dbserver1_inventory_Hike_json`
- saga/order-service/src/main/resources/application.properties:16 binding `payment.response`
- openlinage/debezium-flink/flink-job/src/main/java/io/debezium/examples/openlineage/OrderShippingProcessor.java:109 producer `shipping-orders`
