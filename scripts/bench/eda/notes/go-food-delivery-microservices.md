# go-food-delivery-microservices (mehdihadeli @ 4a59535)

## Idioms
- In-house RabbitMQ bus (`internal/pkg/rabbitmq`, over amqp091) generic over message types. Declaration: `builder.AddProducer(pkg.TypeV1{}, func(...){})` and `AddConsumer(pkg.TypeV1{}, func(...){ WithHandlers(... AddHandler(NewXConsumer(...))) })` in each service's `configurations/rabbitmq/*.go`; names are the message struct type (exchange/queue are derived by the library from the type).
- Publish: `RabbitmqProducer.PublishMessage(ctx, msg, headers)` (var args, null names) in write-service handlers and the order projection.
- Infrastructure: `rabbitmq_producer.go:180` (`channel.PublishWithContext`), `rabbitmq_consumer.go:177` (`channel.Consume`), `rabbitmq-bus.go:311` (delegating `PublishMessage`). Names are runtime values.
- Redis here is cache/asynq client (`pkg/queue`, no enqueue sites in services); `esdb` is only a serializer. Not events.
- Observation: catalogwrite registers only `ProductCreatedV1` as producer but handlers also publish ProductUpdated/Deleted (repo gap, not a scanner one).

## Final numbers (prod)
producers 8 (AddProducer 2 typed, PublishMessage 5 null, amqp publish 1 null), consumers 4 (AddConsumer 3 typed, amqp consume 1 null), bindings 0, test sites 20 (16 producer, 4 consumer), dynamic prod sites 7.

## Precision
All 12 prod sites opened: 12 correct, 0 wrong. Base table had 2 sites (infra only) and the AddProducer/AddConsumer first version also matched the interface/func declarations in `configurations/rabbitmq_configuration_builder.go:12,16,35,49`; fixed by anchoring on a dot or 2+ tab indent.

## Recall
Independent rg for `AddProducer|AddConsumer|PublishMessage|Publish(|Consume(` over internal/services and pkg: 3 AddConsumer + 2 AddProducer + 5 PublishMessage (one in bus) + 2 amqp calls = all present. Base table found 2 of 12.

## Blind spots
- Which handler handles which type is a constructor call inside the AddConsumer closure (`NewProductCreatedConsumer`), not captured.
- Exchange/queue names derived by reflection from type names: not literal.
- Test fixtures use mocks (`bus.On("PublishMessage")`), not matched.
- `files_deeper_than_10 = 20`.

## Anchors
- internal/services/catalogreadservice/internal/products/configurations/rabbitmq/rabbitmq_configuration.go:26,41,61
- internal/services/catalogwriteservice/internal/products/configurations/rabbitmq/rabbitmq_configurations.go:12
- internal/services/orderservice/internal/orders/configurations/rabbitmq/rabbitmq_configurations.go:13
- internal/services/catalogwriteservice/internal/products/features/creatingproduct/v1/create_product_handler.go:75
- internal/pkg/rabbitmq/producer/rabbitmq_producer.go:180
