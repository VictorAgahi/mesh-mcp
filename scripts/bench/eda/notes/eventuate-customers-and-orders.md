# eventuate-customers-and-orders (Eventuate Tram Sagas example, Java 17, annotation style)

Pinned 894f2dbb. Patterns file: `patterns_java.py`. Checked by hand on 2026-11-30.

## Idioms found
- Eventuate Tram Sagas over Kafka. Whole repo has one command channel, `customerService`.
- Consumer: `@EventuateCommandHandler(subscriberId="customerCommandDispatcher", channel="customerService")` on `CustomerCommandHandler.reserveCredit`.
- Producer: annotation-style saga proxy, `@SagaParticipantProxy(channel=CustomerServiceProxy.CHANNEL)` with
  `@SagaParticipantOperation(commandClass=ReserveCreditCommand.class, ...)`; the command is built with
  `CommandWithDestinationBuilder.send(cmd).to(CHANNEL)`, `CHANNEL` is a `static final String = "customerService"` in the same file (constant: not resolved, null).
- Saga: `CreateOrderSaga implements SimpleSaga` (`invokeParticipant(this::reserveCredit)`, `onReply(...)`); started by `sagaInstanceFactory.create(...)` in `OrderSagaService`. No domain events are published.
- `springwolf` docket in order-service `application.properties` documents the eventuate-outbox producer / kafka consumer; no channel names.

## Final numbers (prod / test)
- producers 1 prod (`.to(CHANNEL)`), 1 test (`contractTest/.../AbstractMessagingContractTest.java:27` `messageProducer.send("reserveCreditReply", ...)`)
- consumers 1 prod
- bindings 1 (`@SagaParticipantProxy` declaration; its `channel=` is a constant so the name is null)
- dynamic prod: 1 (the `.to(CHANNEL)` site)
- A bare `@EventListener` in `end-to-end-tests` (CustomersAndOrdersMain) is intentionally no longer a site (see notes of spring-petclinic-microservices).

## Precision
3 of 3 prod sites opened, 3 correct, 0 wrong.

## Recall check
Method: rg `eventuate`, `Channel`, `@Eventuate`, `DomainEvent`, `CommandHandler`, `Saga`, `MessageConsumer`, `SagaParticipant`, over java and properties.
Real sites: 1 command handler, 1 proxy command send, 1 proxy declaration. Scanner: 3 of 3. 0 misses.

## Blind spots
- The reply path is implicit: a Tram command handler returns the reply object, the framework publishes it on the saga reply channel. No site.
- `.to(CHANNEL)` name is a same-file constant, null by rule even though it is trivially `customerService`.
- Saga definition steps (`step().invokeParticipant`) are not sites.

## Anchors
- customer-service/customer-service-credit-reservation-api/src/main/java/io/eventuate/examples/tram/sagas/customersandorders/customers/creditreservationapi/CustomerCommandHandler.java:22 consumer `customerService`
- order-service/order-service-proxies-customer-service/src/main/java/io/eventuate/examples/tram/sagas/customersandorders/orders/proxies/customers/CustomerServiceProxy.java:24 producer (null name)
- order-service/order-service-proxies-customer-service/src/main/java/io/eventuate/examples/tram/sagas/customersandorders/orders/proxies/customers/CustomerServiceProxy.java:13 binding (`@SagaParticipantProxy`)
