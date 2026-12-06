# ftgo-application (Eventuate Tram, Java 8, Gradle multi-module)

Pinned 558dfc53. Patterns file: `patterns_java.py`. Checked by hand against the clone on 2026-11-30.

## Idioms found
- Library: Eventuate Tram (events + commands + sagas) over Kafka/CDC. No Kafka/Rabbit client code in the repo.
- Events published through `DomainEventPublisher` (injected, field named `domainEventPublisher`) or a subclass of
  `AbstractAggregateDomainEventPublisher<Agg, Event>` held in a field named `orderAggregateEventPublisher`,
  `restaurantDomainEventPublisher`, `ticketDomainEventPublisher`: `x.publish(aggregate, events)`.
- Events consumed through `DomainEventHandlersBuilder.forAggregateType("<fqcn>" | CONST).onEvent(...)`.
  Channel name = aggregate class FQCN (string literal) or a constant in a `*Channels` class.
- Commands consumed through `SagaCommandHandlersBuilder.fromChannel("orderService" | CONST).onMessage(...)`.
- Commands sent from sagas: `send(cmd).to(Channels.COMMAND_CHANNEL)` (`CancelOrderSaga`, `ReviseOrderSaga`) and saga participant
  proxies `CommandEndpointBuilder.forCommand(X.class).withChannel(Channels.CONST)`.
- Dispatcher wiring (`SagaCommandDispatcherFactory.make("id", handlers)`, `DomainEventDispatcherFactory.make(...)`) only names subscriber ids.

## Final numbers (prod / test)
- producers 41 prod (17 `.publish(`, 3 `extends AbstractAggregateDomainEventPublisher<` declarations, 21 `.to(`/`.withChannel(`), 13 test
- consumers 9 prod (5 `forAggregateType`, 4 `fromChannel`), 0 test
- bindings 0
- dynamic (null name) prod sites: 43 (7 consumers carry a literal; every producer and every constant channel is null: never resolved)

## Precision
25 opened (random, seed 11), 25 correct, 0 wrong. The 3 class-declaration rows (`java.tram.publisher.class`) are producers by
declaration, not call sites: a publisher class and its `.publish(` calls are counted separately on purpose.

## Recall check
Method: rg for every Tram entry point by symbol (`.publish(`, `EventPublisher.`, `forAggregateType`, `fromChannel`, `withChannel`, `.to(`,
`onMessage`, `onEvent`, dispatcher factories), then compared file:line against the truth.
First run found 5 misses: `OrderService.java` 82/106/126/164 (`orderAggregateEventPublisher.publish`, name did not contain
"domainEventPublisher") and `RestaurantService.java:23` (row was gated on an import the file does not have). Fixed with
row `java.tram.publisher` (any `*Domain|Aggregate*EventPublisher*.publish(`, no import gate). Re-check: 0 misses.

## Blind spots
- Channel names behind constants (`KitchenServiceChannels.COMMAND_CHANNEL`, `OrderServiceChannels.COMMAND_CHANNEL`,
  `AccountingServiceChannels.accountingServiceChannel`, `KitchenServiceChannels.TICKET_EVENT_CHANNEL`): null by rule.
- Saga step definitions (`invokeParticipant(proxy.op)`) are not sites; the proxy `.withChannel(...)` row is the producer.
- Event type names (`onEvent(RestaurantCreated.class)`) are classes, not literals, so no per-event rows.
- `ftgo-order-history-service` DynamoDB `SourceEvent.getAggregateType` is not an outbox type (the outbox row is gated on `ExportedEvent`).

## Anchors
- ftgo-order-service/src/main/java/net/chrisrichardson/ftgo/orderservice/messaging/OrderEventConsumer.java:21 consumer `net.chrisrichardson.ftgo.restaurantservice.domain.Restaurant`
- ftgo-order-service/src/main/java/net/chrisrichardson/ftgo/orderservice/service/OrderCommandHandlers.java:29 consumer `orderService`
- ftgo-accounting-service/src/main/java/net/chrisrichardson/ftgo/accountingservice/messaging/AccountingServiceCommandHandler.java:28 consumer `accountingService`
- ftgo-order-service/src/main/java/net/chrisrichardson/ftgo/orderservice/domain/OrderService.java:82 producer (null name)
- ftgo-order-service/src/main/java/net/chrisrichardson/ftgo/orderservice/sagas/cancelorder/CancelOrderSaga.java:49 producer (constant channel)
