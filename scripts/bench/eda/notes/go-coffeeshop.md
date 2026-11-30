# go-coffeeshop (thangchung @ 22d3319)

## Idioms
- Four services (counter, barista, kitchen, product) over RabbitMQ using a thin wrapper in `pkg/rabbitmq` (amqp091-go): `EventPublisher.Publish(ctx, body, contentType)` and `EventConsumer.StartConsumer(worker)`.
- Names are literal option calls in `cmd/<svc>/main.go`: `pkgPublisher.ExchangeName("...")`, `BindingKey`, `MessageTypeName("barista-order-created")`; `pkgConsumer.ExchangeName/QueueName/BindingKey`. These are the only literal names in the repo and are stored as bindings. Topology: counter publishes to barista-order-exchange and kitchen-order-exchange, consumes counter-order-exchange/queue; barista and kitchen consume their own exchange/queue and publish to counter-order-exchange.
- Publish call sites hold the wrapper in a field named `*Pub` (counterPub, baristaEventPub, kitchenEventPub) and sit in files without any amqp/rabbitmq import; the base table missed `internal/counter/usecases/orders/service.go:69,78`.

## Final numbers (prod)
producers 8 (4 caller-side wrapper calls + 2 pass-throughs in publishers.go + 2 in pkg publisher.go), consumers 4 (StartConsumer x3 + amqp Consume x1), bindings 14, test sites 0, dynamic prod sites 12 (all producer/consumer sites; names live only in the bindings).
Producers: service.go:69,78; barista_ordered.go:73; kitchen_ordered.go:77; publishers.go:36,50; publisher.go:68,87.

## Precision
All 26 sites opened: 26 correct, 0 wrong (publishers.go:36,50 and publisher.go:68 are wrapper-internal pass-throughs; real but not distinct emission points).

## Recall
Independent rg for `Publish|PublishWithContext|Consume|StartConsumer|ExchangeName|QueueName|BindingKey|MessageTypeName`: 8 publishes, 4 consume/start, 14 option literals; all found. Base table had 7 sites (missed service.go x2, all StartConsumer and all literal names). New rows: `go.pubwrapper.publish` (gated on `EventPub`), `go.pubwrapper.exchange|msgtype`, `go.conwrapper.queue|exchange|start`. `(?<!Pub)` keeps `go.amqp.publish` from double counting.

## Blind spots
- Which function publishes to which exchange is data flow (field injected via wire + Configure in main.go).
- The consumer worker (`a.Worker`) dispatches by message type string at runtime.
- Constant names are not resolved; the configs are literal here, so no gap in this repo.

## Anchors
- cmd/counter/main.go:109,115,121-122 (exchanges, queue)
- internal/counter/usecases/orders/service.go:69,78
- internal/kitchen/eventhandlers/kitchen_ordered.go:77
- pkg/rabbitmq/publisher/publisher.go:87 (PublishWithContext)
- pkg/rabbitmq/consumer/consumer.go:82 (Consume)
