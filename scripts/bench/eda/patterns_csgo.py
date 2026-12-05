"""Cold-scan patterns for this stack group. Edit only this file; one row per library idiom (see scan_truth.P)."""
from patterns_base import P, LIT

# Lines that are a comment never count: prefix every C# call regex with NC.
NC = r"^(?!\s*//).*?"

PATTERNS = [
    # ---- C# --------------------------------------------------------------------------------------------
    # MassTransit: IConsumer<T> (type name), Publish/Send under any variable name (mediator receivers excluded),
    # AddConsumer registrations and ReceiveEndpoint queue literals as bindings.
    P("cs.masstransit.consumer", "cs", "consumer", "masstransit", NC + r"\bIConsumer<(\w+)>", None, ["MassTransit"]),
    P("cs.masstransit.publish", "cs", "producer", "masstransit", NC + r"(?<!ediator)\.Publish(?:<(\w+)>)?\(\s*(?:new\s+(\w+))?", None, ["MassTransit"]),
    P("cs.masstransit.send", "cs", "producer", "masstransit", NC + r"[eE]ndpoint\w*\.Send(?:<(\w+)>)?\(\s*(?:new\s+(\w+))?", None, ["MassTransit"]),
    P("cs.masstransit.addconsumer", "cs", "binding", "masstransit", NC + r"\.AddConsumers?(?:<(\w+)>)?\(", None, ["MassTransit"]),
    P("cs.masstransit.receiveendpoint", "cs", "binding", "masstransit", r'\.ReceiveEndpoint\(\s*"([^"]+)"', None, ["MassTransit"]),
    # eShop-style custom IEventBus: subscriptions by type; publish through any *Bus* receiver (_eventBus, externalEventBus, bus).
    P("cs.eshopbus.subscribe", "cs", "consumer", "eshopbus", NC + r"\.AddSubscription<(\w+)\s*,"),
    P("cs.eshopbus.publish", "cs", "producer", "eshopbus", NC + r"\b\w*[bB]us\w*\.PublishAsync\(\s*(?:new\s+(\w+)|\w)"),
    # eShop emits through an outbox/wrapper whose argument is a local variable; the event type is only visible at
    # the construction site, so that is the typed producer row (requires the eShop bus or its event services).
    P("cs.eshopbus.construct", "cs", "producer", "eshopbus", NC + r"\bnew\s+(\w+IntegrationEvent)\(", None, ["IEventBus", "EventService"]),
    P("cs.rabbit.publish", "cs", "producer", "rabbit", r"\.BasicPublish(?:Async)?\(", r'routingKey\s*:\s*"([^"]+)"|BasicPublish(?:Async)?\(\s*"[^"]*"\s*,\s*"([^"]+)"'),
    P("cs.rabbit.consume", "cs", "consumer", "rabbit", r"\.BasicConsume(?:Async)?\(", r'queue\s*:\s*"([^"]+)"|BasicConsume(?:Async)?\(\s*"([^"]+)"'),
    P("cs.rabbit.queuedeclare", "cs", "binding", "rabbit", r'\.QueueDeclare(?:Async)?\(\s*(?:queue\s*:\s*)?"([^"]+)"'),
    P("cs.kafka.produce", "cs", "producer", "kafka", r'\.Produce(?:Async)?\(\s*"([^"]+)"', None, ["Confluent.Kafka"]),
    P("cs.kafka.subscribe", "cs", "consumer", "kafka", r'\.Subscribe\(\s*"([^"]+)"', None, ["Confluent.Kafka"]),
    P("cs.servicebus.sender", "cs", "producer", "servicebus", r'\.CreateSender\(', r'CreateSender\(\s*"([^"]+)"', ["ServiceBus"]),
    P("cs.servicebus.processor", "cs", "consumer", "servicebus", r'\.CreateProcessor\(', r'CreateProcessor\(\s*"([^"]+)"', ["ServiceBus"]),
    P("cs.nservicebus.handler", "cs", "consumer", "nservicebus", NC + r"(?<!interface )\bIHandleMessages<(\w+)>", None, ["NServiceBus"]),
    P("cs.nservicebus.publish", "cs", "producer", "nservicebus", NC + r"\b\w*(?:[cC]ontext|[sS]ession)\.(?:Publish|Send)(?:<(\w+)>|\(\s*new\s+(\w+))", None, ["NServiceBus"]),
    # In-process buses: MediatR notifications (and the Mediator lib / Squirrel IDomainEventHandler<T> wrapper).
    P("cs.mediatr.notification", "cs", "consumer", "mediatr", NC + r"(?<!interface )\bINotificationHandler<(\w+)>"),
    P("cs.mediatr.domainhandler", "cs", "consumer", "mediatr", NC + r"(?<!interface )\bIDomainEventHandler<(\w+)>"),
    P("cs.mediatr.publish", "cs", "producer", "mediatr", NC + r"\b\w*[mM]ediator\w*\.Publish\("),
    # Aggregates raise in-process domain events (eShop, run-aspnetcore, food-delivery). Name only when the arg is
    # `new X(...)` or `X.Of(...)`; a variable stays null. (?<!void ) skips the base-class definition.
    P("cs.mediatr.raise", "cs", "producer", "mediatr", NC + r"(?<!void )\bAddDomainEvents?\(", r"AddDomainEvents?\(\s*(?:new\s+(\w+)|(\w+)\.Of\()"),
    # Wolverine (Squirrel.Integration.Wolverine in food-delivery-microservices): a handler is any class with
    # Handle(TMessage, Envelope); topology is declared per type. Publish is the typed producer declaration,
    # Listen is the consumer-side binding (the Handle row is the consumer site).
    P("cs.wolverine.handle", "cs", "consumer", "wolverine", NC + r"\bHandle\(\s*(\w+)\s+\w+\s*,\s*Envelope\b", None, ["Wolverine"]),
    P("cs.wolverine.publishto", "cs", "producer", "wolverine", NC + r"\.PublishToPrimaryExchange<(\w+)>\(", None, ["Wolverine"]),
    P("cs.wolverine.listento", "cs", "binding", "wolverine", NC + r"\.ListenToPrimaryExchange<(\w+)>\(", None, ["Wolverine"]),
    P("cs.dapr.topic", "cs", "consumer", "dapr", r'\[Topic\(\s*"[^"]+"\s*,\s*"([^"]+)"'),
    P("cs.dapr.publish", "cs", "producer", "dapr", r'\.PublishEventAsync\(\s*"[^"]+"\s*,\s*"([^"]+)"'),
    P("cs.marten.append", "cs", "producer", "eventstore", r"\.Events\.(?:Append|StartStream)\(", None, ["Marten"]),
    # ---- Go --------------------------------------------------------------------------------------------
    P("go.nats.publish", "go", "producer", "nats", r"\.(?:Publish|PublishMsg|PublishAsync|Request)\(", LIT, ["nats-io", "nats.go"]),
    P("go.nats.subscribe", "go", "consumer", "nats", r"\.(?:Subscribe|QueueSubscribe|ChanSubscribe|SubscribeSync)\(", LIT, ["nats-io", "nats.go"]),
    # (?<!Pub) leaves `somePub.Publish(...)` wrapper calls to go.pubwrapper.publish below (no double count).
    P("go.amqp.publish", "go", "producer", "rabbit", r"(?<!Pub)\.(?:Publish|PublishWithContext)\(", r"""\.Publish(?:WithContext)?\([^"\n]*"[^"\n]*"\s*,\s*"([^"]+)"|\.Publish(?:WithContext)?\(\s*"([^"]*)\"""", ["amqp", "rabbitmq"]),
    P("go.amqp.consume", "go", "consumer", "rabbit", r"\.Consume\(\s*", r'^\.Consume\(\s*(?:ctx\s*,\s*)?"([^"\n]+)"', ["amqp", "rabbitmq"]),
    P("go.amqp.queuedeclare", "go", "binding", "rabbit", r'\.QueueDeclare\(\s*"([^"]+)"', None, ["amqp", "rabbitmq"]),
    P("go.amqp.exchangedeclare", "go", "binding", "rabbit", r'\.ExchangeDeclare\(\s*"([^"]+)"', None, ["amqp", "rabbitmq"]),
    # go-coffeeshop: EventPublisher/EventConsumer wrappers over amqp. Callers hold the wrapper in a field named
    # *Pub (counterPub, baristaEventPub) and sit in files with no amqp/rabbitmq import, so gate on the type name.
    P("go.pubwrapper.publish", "go", "producer", "rabbit", r"\b\w*Pub\.Publish\(\s*ctx\b", None, ["EventPub"]),
    # Their exchange / queue / message type names are literal option calls in cmd/*/main.go.
    P("go.conwrapper.start", "go", "consumer", "rabbit", r"\.StartConsumer\("),
    P("go.pubwrapper.exchange", "go", "binding", "rabbit", r'\b\w*[pP]ublisher\.ExchangeName\(\s*"([^"]+)"'),
    P("go.pubwrapper.msgtype", "go", "binding", "rabbit", r'\b\w*[pP]ublisher\.MessageTypeName\(\s*"([^"]+)"'),
    P("go.conwrapper.queue", "go", "binding", "rabbit", r'\b\w*[cC]onsumer\.QueueName\(\s*"([^"]+)"'),
    P("go.conwrapper.exchange", "go", "binding", "rabbit", r'\b\w*[cC]onsumer\.ExchangeName\(\s*"([^"]+)"'),
    # go-food-delivery-microservices: builder.AddProducer(pkg.Type{}, ...) / .AddConsumer(pkg.Type{}, ...) and
    # producer.PublishMessage(ctx, msg, headers). The AddProducer/AddConsumer call regex skips the interface
    # declaration (1-tab bare name) and func definitions (preceded by a receiver, not a dot). Names are the message struct type; PublishMessage args are variables.
    P("go.mdhbus.addproducer", "go", "producer", "rabbit", r"(?:\.|^\t\t+)AddProducer\(", r"AddProducer\(\s*(?:\w+\.)?(\w+)\{", ["rabbitmq"]),
    P("go.mdhbus.addconsumer", "go", "consumer", "rabbit", r"(?:\.|^\t\t+)AddConsumer\(", r"AddConsumer\(\s*(?:\w+\.)?(\w+)\{", ["rabbitmq"]),
    P("go.mdhbus.publishmessage", "go", "producer", "rabbit", r"\.PublishMessage\(", None, ["rabbitmq"]),
    P("go.kafkago.writer", "go", "producer", "kafka", r"kafka\.NewWriter\(|kafka\.Writer\{", r'Topic:\s*"([^"]+)"', ["segmentio/kafka-go"]),
    P("go.kafkago.reader", "go", "consumer", "kafka", r"kafka\.NewReader\(", r'Topic:\s*"([^"]+)"', ["segmentio/kafka-go"]),
    P("go.sarama.send", "go", "producer", "kafka", r"\bProducerMessage\{", r'Topic:\s*"([^"]+)"', ["sarama"]),
    P("go.sarama.consume", "go", "consumer", "kafka", r"\.(?:ConsumePartition|Consume)\(", LIT, ["sarama"]),
    P("go.watermill.publish", "go", "producer", "watermill", r"\.Publish\(\s*" + LIT, None, ["watermill"]),
    P("go.watermill.subscribe", "go", "consumer", "watermill", r"\.Subscribe\([^,\n]+,\s*" + LIT, None, ["watermill"]),
    P("go.watermill.handler", "go", "consumer", "watermill", r"\.AddHandler\(\s*" + LIT, None, ["watermill"]),
    P("go.redis.publish", "go", "producer", "redis", r"\.Publish\(\s*\w+\s*,\s*" + LIT, None, ["go-redis"]),
    P("go.redis.subscribe", "go", "consumer", "redis", r"\.(?:Subscribe|PSubscribe)\(\s*\w+\s*,\s*" + LIT, None, ["go-redis"]),
    # Dapr (added by the orchestrator from the TS/Python worker's report on dapr/samples)
    P("go.dapr.publishevent", "go", "producer", "dapr", r'\.PublishEvent\(\s*\w+\s*,\s*[^,\n]+,\s*(?:"([^"]+)"|\w)', None, ["dapr"]),
    P("go.dapr.addtopichandler", "go", "consumer", "dapr", r'\.AddTopicEventHandler\(', r'Topic:\s*"([^"]+)"', ["dapr"]),
    P("go.dapr.subscribe.route", "go", "consumer", "dapr", r'\bPubSubName\s*:', r'Topic:\s*"([^"]+)"', ["dapr/subscribe"]),
]
