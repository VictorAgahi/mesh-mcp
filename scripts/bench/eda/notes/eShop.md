# eShop (dotnet/eShop @ 3c6e531)

## Idioms
- Custom `IEventBus` (src/EventBus) over RabbitMQ (`EventBusRabbitMQ/RabbitMQEventBus.cs`). Event name = `@event.GetType().Name`, used as routing key on exchange `eshop_event_bus` (runtime-built, so the rabbit rows have null names).
- Consumers: `eventBus.AddSubscription<TEvent, THandler>()` (18 sites, 6 services) plus `IIntegrationEventHandler<T>` classes (18, one per subscription).
- Producers: `eventBus.PublishAsync(var)` (4 sites: Catalog wrapper, Ordering outbox flush, OrderProcessor grace period, PaymentProcessor); argument is a variable, so null name. Ordering and Catalog write an outbox first (`AddAndSaveEventAsync`, `SaveEventAndCatalogContextChangesAsync`) then flush through the bus.
- The event type is only visible where the event is built, so `cs.eshopbus.construct` (`new XIntegrationEvent(`, gated on IEventBus/EventService in file) is the typed producer row: 13 prod sites.
- In-process: MediatR `INotificationHandler<TDomainEvent>` (7), `mediator.Publish(domainEvent)` in `Ordering.Infrastructure/MediatorExtension.cs:19` (null name), aggregates raise via `AddDomainEvent(new X(..))` (8 prod, 1 null).

## Final numbers (prod)
producers 27 (eshopbus 17: 4 PublishAsync null + 13 typed; mediatr 9; rabbit 1), consumers 26 (eshopbus 18, mediatr 7, rabbit 1), bindings 0, test sites 3 (construct in PaymentProcessorTests.cs:26, 2 AddDomainEvent in OrderAggregateTest.cs), dynamic prod sites 8.

## Precision
25 of 56 opened (random, seed 9, non-test): 25 correct, 0 wrong. Roles and literal names all verified against source.

## Recall
Independent method: rg for `IIntegrationEventHandler<`, `PublishAsync`, `AddAndSaveEventAsync`, `new \w+IntegrationEvent(`, `INotificationHandler`, `AddDomainEvent`, `mediator.Publish`. Handlers 18 = subscriptions 18; PublishAsync 4/4; emission points 13/13; INotificationHandler 7/7; AddDomainEvent 8/8 non-test. Misses found and fixed during the work: only the typed emission sites (CatalogApi.cs:399 initially missed because the gate string was too narrow; fixed by gating on `EventService`). Remaining gap: none known for src/.

## Blind spots
- Names of events published through `PublishAsync(evt)` / `AddAndSaveEventAsync(evt)` need data flow; the truth only gets the type from the construct row. A tool that links the wrapper call to the event type may legitimately find 17 typed producers where truth has 13.
- Exchange/routing key are runtime values (type name), not literals.
- `eventBus.AddRabbitMqEventBus("eventbus")` connection name is Aspire config, not a topic.

## Anchors
- src/Ordering.API/Extensions/Extensions.cs:57-61 (5 AddSubscription consumers)
- src/WebApp/Extensions/Extensions.cs:45-50 (6 subscriptions)
- src/PaymentProcessor/IntegrationEvents/EventHandling/OrderStatusChangedToStockConfirmedIntegrationEventHandler.cs:32 (PublishAsync) and :23/:27 (typed producers)
- src/Ordering.API/Application/DomainEventHandlers/OrderStatusChangedToPaidDomainEventHandler.cs:32 (outbox producer, typed)
- src/EventBusRabbitMQ/RabbitMQEventBus.cs:97 (BasicPublishAsync) and :274 (BasicConsumeAsync)
