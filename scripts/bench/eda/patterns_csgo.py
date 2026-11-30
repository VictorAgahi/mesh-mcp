"""Cold-scan patterns for this stack group. Edit only this file; one row per library idiom (see scan_truth.P)."""
from patterns_base import P, LIT

PATTERNS = [
    # ---- C# --------------------------------------------------------------------------------------------
    P("cs.masstransit.consumer", "cs", "consumer", "masstransit", r"\bIConsumer<(\w+)>"),
    P("cs.masstransit.publish", "cs", "producer", "masstransit", r"\.Publish<(\w+)>\(|\.Publish\(\s*new\s+(\w+)", None, ["MassTransit"]),
    P("cs.eshopbus.subscribe", "cs", "consumer", "eshopbus", r"\.AddSubscription<(\w+)\s*,"),
    P("cs.eshopbus.publish", "cs", "producer", "eshopbus", r"[eE]ventBus\w*\.PublishAsync\(\s*(?:new\s+(\w+)|\w)"),
    P("cs.rabbit.publish", "cs", "producer", "rabbit", r"\.BasicPublish(?:Async)?\(", r'routingKey\s*:\s*"([^"]+)"|BasicPublish(?:Async)?\(\s*"[^"]*"\s*,\s*"([^"]+)"'),
    P("cs.rabbit.consume", "cs", "consumer", "rabbit", r"\.BasicConsume(?:Async)?\(", r'queue\s*:\s*"([^"]+)"|BasicConsume(?:Async)?\(\s*"([^"]+)"'),
    P("cs.rabbit.queuedeclare", "cs", "binding", "rabbit", r'\.QueueDeclare(?:Async)?\(\s*(?:queue\s*:\s*)?"([^"]+)"'),
    P("cs.kafka.produce", "cs", "producer", "kafka", r'\.Produce(?:Async)?\(\s*"([^"]+)"', None, ["Confluent.Kafka"]),
    P("cs.kafka.subscribe", "cs", "consumer", "kafka", r'\.Subscribe\(\s*"([^"]+)"', None, ["Confluent.Kafka"]),
    P("cs.servicebus.sender", "cs", "producer", "servicebus", r'\.CreateSender\(\s*"([^"]+)"'),
    P("cs.servicebus.processor", "cs", "consumer", "servicebus", r'\.CreateProcessor\(\s*"([^"]+)"'),
    P("cs.mediatr.notification", "cs", "consumer", "mediatr", r"\bINotificationHandler<(\w+)>"),
    P("cs.dapr.topic", "cs", "consumer", "dapr", r'\[Topic\(\s*"[^"]+"\s*,\s*"([^"]+)"'),
    P("cs.dapr.publish", "cs", "producer", "dapr", r'\.PublishEventAsync\(\s*"[^"]+"\s*,\s*"([^"]+)"'),
    P("cs.marten.append", "cs", "producer", "eventstore", r"\.Events\.(?:Append|StartStream)\(", None, ["Marten"]),
    # ---- Go --------------------------------------------------------------------------------------------
    P("go.nats.publish", "go", "producer", "nats", r"\.(?:Publish|PublishMsg|PublishAsync|Request)\(", LIT, ["nats-io", "nats.go"]),
    P("go.nats.subscribe", "go", "consumer", "nats", r"\.(?:Subscribe|QueueSubscribe|ChanSubscribe|SubscribeSync)\(", LIT, ["nats-io", "nats.go"]),
    P("go.amqp.publish", "go", "producer", "rabbit", r"\.(?:Publish|PublishWithContext)\(", r"""\.Publish(?:WithContext)?\([^"\n]*"[^"\n]*"\s*,\s*"([^"]+)"|\.Publish(?:WithContext)?\(\s*"([^"]*)\"""", ["amqp", "rabbitmq"]),
    P("go.amqp.consume", "go", "consumer", "rabbit", r"\.Consume\(\s*", LIT, ["amqp", "rabbitmq"]),
    P("go.amqp.queuedeclare", "go", "binding", "rabbit", r'\.QueueDeclare\(\s*"([^"]+)"', None, ["amqp", "rabbitmq"]),
    P("go.amqp.exchangedeclare", "go", "binding", "rabbit", r'\.ExchangeDeclare\(\s*"([^"]+)"', None, ["amqp", "rabbitmq"]),
    P("go.kafkago.writer", "go", "producer", "kafka", r"kafka\.(?:Writer|NewWriter)\b", r'Topic:\s*"([^"]+)"', ["segmentio/kafka-go"]),
    P("go.kafkago.reader", "go", "consumer", "kafka", r"kafka\.(?:Reader|NewReader|ReaderConfig)\b", r'Topic:\s*"([^"]+)"', ["segmentio/kafka-go"]),
    P("go.sarama.send", "go", "producer", "kafka", r"\bProducerMessage\{", r'Topic:\s*"([^"]+)"', ["sarama"]),
    P("go.sarama.consume", "go", "consumer", "kafka", r"\.(?:ConsumePartition|Consume)\(", LIT, ["sarama"]),
    P("go.watermill.publish", "go", "producer", "watermill", r"\.Publish\(\s*" + LIT, None, ["watermill"]),
    P("go.watermill.subscribe", "go", "consumer", "watermill", r"\.Subscribe\([^,\n]+,\s*" + LIT, None, ["watermill"]),
    P("go.watermill.handler", "go", "consumer", "watermill", r"\.AddHandler\(\s*" + LIT, None, ["watermill"]),
    P("go.redis.publish", "go", "producer", "redis", r"\.Publish\(\s*\w+\s*,\s*" + LIT, None, ["go-redis"]),
    P("go.redis.subscribe", "go", "consumer", "redis", r"\.(?:Subscribe|PSubscribe)\(\s*\w+\s*,\s*" + LIT, None, ["go-redis"]),
]
