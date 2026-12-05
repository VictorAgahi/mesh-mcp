# sample-spring-kafka-microservices (Spring Kafka + Kafka Streams, 3 services)

Pinned ca888d18. Patterns file: `patterns_java.py`. Checked by hand on 2026-11-30.

## Idioms found
- Spring Kafka: `KafkaTemplate<Long, Order> template` (variable literally named `template`, not `kafkaTemplate`) with `template.send("orders", id, order)`;
  `@KafkaListener(id = "orders", topics = "orders", groupId = "payment")`.
- Kafka Streams in order-service `OrderApp`: `@EnableKafkaStreams`, `builder.stream("payment-orders", Consumed.with(...))`,
  `builder.stream("stock-orders")`, `.to("orders")`, `builder.stream("orders")` for a KTable.
- Topic declarations: `TopicBuilder.name("orders" | "payment-orders" | "stock-orders")` in `@Bean NewTopic`.
- Topology: order-service -> orders; payment-service and stock-service listen on `orders`, publish `payment-orders` / `stock-orders`; order-service joins both and writes `orders`.
- Everything is literal: no config-driven names, no yml topic keys.

## Final numbers (prod / test)
- producers 5 prod (4 `template.send`, 1 Kafka Streams `.to`), 6 test (component tests send to `orders`)
- consumers 5 prod (2 `@KafkaListener`, 3 `builder.stream`)
- bindings 3 (the three `TopicBuilder.name`)
- dynamic prod: 0

## Precision
All 13 prod producer/consumer sites and the 3 bindings opened: 16 of 16 correct, 0 wrong.

## Recall check
Method: rg `send(`, `Template`, `Kafka`, `TopicBuilder`, `NewTopic` over all java. Real prod sites: 4 sends, 2 listeners, 3 stream sources, 1 stream sink, 3 topic beans. Scanner: 13 of 13 + 3 of 3.
The original scanner (truth before this change) missed all 4 `template.send` (variable `template` not `kafkaTemplate`) and the TopicBuilder rows; fixed by gating on a `KafkaTemplate` type in the file
and accepting any `*[tT]emplate*` variable (`java.kafka.template.send`; rabbit/jms/rest names excluded) plus `java.kafka.topic.declare`. Re-check: 0 misses.

## Blind spots
- `OrderController.getKafkaStreams()` is an interactive-query read, not an event site.
- `template.receive(...)` in tests is a consumer by another name; not modeled (test only).
- A template variable that is not named `*template*` would be missed.

## Anchors
- order-service/src/main/java/pl/piomin/order/OrderApp.java:72 consumer `payment-orders`
- order-service/src/main/java/pl/piomin/order/OrderApp.java:80 producer `orders`
- payment-service/src/main/java/pl/piomin/payment/PaymentApp.java:30 consumer `orders`
- stock-service/src/main/java/pl/piomin/stock/service/OrderManageService.java:36 producer `stock-orders`
- order-service/src/main/java/pl/piomin/order/OrderApp.java:43 binding `orders`
