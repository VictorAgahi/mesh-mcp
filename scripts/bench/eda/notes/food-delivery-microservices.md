# food-delivery-microservices (mehdihadeli @ a5750a9)

## Idioms
- Messaging is a closed in-house NuGet stack (Squirrel building blocks: `IExternalEventBus`, `Squirrel.Integration.Wolverine`); its source is not in the repo. Wolverine over RabbitMQ.
- Integration events are `record XV1 : IntegrationEvent` in `Services.Shared`. Topology is declared per feature in `WolverineExtensions.cs`: `options.PublishToPrimaryExchange<T>()` (7, typed producers) and `options.ListenToPrimaryExchange<T>()` (4, consumer bindings).
- Consumers are convention handlers: `class XConsumer { Task Handle(TMessage m, Envelope env) }` tagged `[AsyncApi]` (7).
- Explicit publishes: `externalEventBus.PublishAsync(var)` / `bus.PublishAsync(var)` in Identity `RegisterUser.cs:174`, `UpdateUserState.cs:71` (null names; a third in ProductCreatedNotification.cs:19 is commented out and excluded).
- Domain events (in-process, Mediator lib): `IDomainEventHandler<T>` (11) and `AddDomainEvents(...)` raises in aggregates (14 prod). Domain-to-integration mapping uses outbox mappers (`ProductEventMapper`, `CustomersEventMapper`) that construct the V1 events; no direct publish call.

## Final numbers (prod)
producers 23 (wolverine 7, mediatr 14, eshopbus 2 null), consumers 18 (wolverine 7, mediatr 11), bindings 4 (ListenToPrimaryExchange), test sites 6 (SharedFixture.cs bus.PublishAsync x2 and AddDomainEvents in AggregateTests), dynamic prod sites 2.

## Precision
25 of 51 opened (random, seed 9): 25 correct, 0 wrong. A commented `IConsumer<TMessage>` in tests/.../SharedFixture.cs:489 was a false positive of the base table; removed via comment-skipping prefix (`NC`).

## Recall
Independent rg: `Handle(.*Envelope` 7/7, `PrimaryExchange` 11/11 (7 publish, 4 listen), `IDomainEventHandler` 11/11, `PublishAsync` 2 non-comment/2, `AddDomainEvents` 14/14. Base table found only 1 of the 2 PublishAsync sites (receiver `bus`) and none of the Wolverine/domain-handler sites; fixed by `cs.wolverine.*`, `cs.mediatr.domainhandler`, `cs.mediatr.raise`, widened `cs.eshopbus.publish`.
Remaining gap: outbox mapper construct sites (ProductEventMapper.cs:33-69, CustomersEventMapper.cs:20-21, RestockSubscriptionsEventMapper.cs:19) are not rows (they are mapping code, not publish calls; the types are covered by publishto rows). Retry/background `IMessageBus`-style dispatch lives in the NuGet package.

## Blind spots
- Actual send/receive is in the closed Squirrel package; only the declaration surface is visible.
- Topic/exchange names come from the type via package conventions (`PrimaryExchange`), not literals.
- `files_deeper_than_10 = 20`: crawler default depth 10 would lose some Catalogs/Customers feature files (depth up to 12).

## Anchors
- src/Services/Catalogs/FoodDelivery.Services.Catalogs/Products/WolverineExtensions.cs:11-13 (3 producers)
- src/Services/Customers/FoodDelivery.Services.Customers/Products/WolverineExtensions.cs:11-12 (2 bindings)
- src/Services/Customers/.../Products/Features/CreatingProduct/v1/Events/Integration/External/ProductCreatedConsumer.cs:12
- src/Services/Identity/FoodDelivery.Services.Identity/Users/Features/RegisteringUser/v1/RegisterUser.cs:174
- src/Services/Catalogs/FoodDelivery.Services.Catalogs/Products/Features/CreatingProduct/v1/Events/Domain/ProductCreated.cs:85
