# digital-restaurant (Axon Framework, Kotlin 289 files + 4 Java, DDD/CQRS/ES, microservices over Axon + RabbitMQ)

Pinned 920248e6. Patterns file: `patterns_java.py` (the java group rows also scan .kt). Checked 2026-11-30.

## Idioms found
- Axon commands: `@CommandHandler` on aggregate constructors/methods (`Order.kt`, `CourierOrder.kt`, ...) and on handler classes; sent with
  `commandGateway.send(Cmd(...))` from REST/WebSocket controllers (`CommandController.kt`, `WebController.kt`) and from sagas.
- Axon events: published by `apply(XxxEvent(...))` inside aggregates. In Kotlin this is a statically imported bare `apply(...)`
  (not `AggregateLifecycle.apply`); one direct `eventBus.publish(asEventMessage(...))` in `CourierCommandHandler.kt:15`.
- Event consumption: `@EventSourcingHandler` (aggregate state rebuild), `@EventHandler` (query/read-model handlers, `@AllowReplay`), `@SagaEventHandler` (+ `@StartSaga`/`@EndSaga`) in `OrderSaga.kt`, `CourierOrderSaga.kt`, ...
- `@QueryHandler` (30) exists; queries are not events and are not modeled.
- Microservice variants: `AxonAndRabbitConfiguration.kt` declares `FanoutExchange(axon.amqp.exchange)` and a saga `Queue(spring.application.sagaqueue)`; the 4 Java
  `AMQPMessageSourceConfiguration` classes consume it with `@RabbitListener(queues = "${spring.application.sagaqueue}")` (placeholder -> null name).
  Values are in each app's `application.yml` (`sagaqueue: order.saga.event.stream|customer...|restaurant...|courier...`, `amqp.exchange: events.fanout.exchange`).
- The repo has many app variants (monolith, monolith-rest, monolith-websockets, microservices, microservices-rest, -rest-2, -websockets) built on shared `drestaurant-libs`: libs sites appear once, app sites once per variant.

## Final numbers (prod / test)
- producers 84 prod (21 `apply(`, 63 `*Gateway/EventBus.send|sendAndWait|publish`), 0 test
- consumers 157 prod (20 `@CommandHandler`, 114 `@EventHandler|@SagaEventHandler`, 19 `@EventSourcingHandler`, 4 `@RabbitListener`), 0 test
- bindings 8 (4 `sagaqueue:`, 4 `amqp.exchange:` in yml)
- dynamic prod: 241 (every Axon site: payload type is a class, not a literal; the 4 rabbit listeners are placeholders)

## Precision
25 opened (random, seed 3), 25 correct, 0 wrong. Caveat on semantics: `@EventSourcingHandler` is an in-aggregate state reducer (replay of own events), not a cross-service consumer; kept as its own pattern id `java.axon.eventsourcing` so a comparison can drop it.

## Recall check
Method: independent rg counts per annotation/call over all .kt/.java (comments and imports excluded):
`@CommandHandler` 20 = scanner 20; `@EventHandler` 100 + `@SagaEventHandler` 14 = 114 = scanner 114; `@EventSourcingHandler` 19 = 19; `*Gateway.send|publish|sendAndWait` 63 = 62 gateway + 1 `eventBus.publish` (scanner 63); bare `apply(` 21 = 21; `@RabbitListener` 4 = 4.
Before the fix the old truth had 62 "apply" sites that were really `commandGateway.send` calls and 0 of the 21 Kotlin `apply(...)` event emissions, no `@SagaEventHandler`.
Fixes: `java.axon.apply` now matches the bare `apply(Xxx(` form (gated on `AggregateLifecycle` in file), `java.axon.gateway` matches any `*Gateway*`/`*EventBus*` receiver, `@SagaEventHandler` added. Re-check: 0 misses.

## Blind spots
- Event and command names are class names (`OrderCreatedEvent`), never string literals: all Axon sites are null-named by rule.
- Axon routes events through the (Rabbit) fanout exchange by framework wiring, not by code at the producer site.
- `@QueryHandler` / `queryGateway` and subscription queries not modeled.
- Axon dispatch interceptors, deadlines and `SpringAMQPPublisher` auto-config are not visible.

## Anchors
- drestaurant-libs/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:26 consumer (`@CommandHandler`)
- drestaurant-libs/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrder.kt:28 producer (`apply(CourierOrderCreatedEvent(...))`)
- drestaurant-libs/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierOrderSaga.kt:28 consumer (`@SagaEventHandler`)
- drestaurant-libs/drestaurant-courier/src/main/kotlin/com/drestaurant/courier/domain/CourierCommandHandler.kt:15 producer (`eventBus.publish`)
- drestaurant-apps/drestaurant-microservices-rest/drestaurant-microservices-rest-order/src/main/java/com/drestaurant/configuration/AMQPMessageSourceConfiguration.java:21 consumer (rabbit, null)
