"""Cold-scan patterns for this stack group. Edit only this file; one row per library idiom (see scan_truth.P)."""
from patterns_base import P, LIT

# Dapr programmatic subscription: a `topic` key (quoted or bare) in a /dapr/subscribe response; commented lines skipped.
TOPICKEY = r"""^(?!\s*(?://|#|\*)).*?(?<![\w.])['"]?topic['"]?\s*:\s*(?:['"`]([^'"`\n]+)['"`])?"""
# Dapr HTTP publish URL: /publish/<pubsub>/<topic>, or the older /publish/<topic>; ${...} or {...} parts give a null name.
HTTPPUB = (r"""^(?!\s*(?://|#|\*)).*?/publish/(?:(?:[\w.-]+|\$\{[^}]+\}|\{[^}]+\})/(?:([A-Za-z][\w-]*)|\$\{[^}]*\}|\{[^}]*\})"""
           r"""|([A-Za-z][\w-]*)\b|\$\{|\{)""")

PATTERNS = [
    # ---- Python ----------------------------------------------------------------------------------------
    P("py.celery.task", "py", "consumer", "celery", r"@(?:shared_task|\w+\.task)\b", None, ["celery"]),
    P("py.celery.delay", "py", "producer", "celery", r"\.(?:delay|apply_async)\(", None, ["celery"]),
    P("py.nats.publish", "py", "producer", "nats", r"\b(?:nc|js|nats|client|jetstream)\.(?:publish|publish_async|request)\(", r'\.\w+\(\s*(?:subject\s*=\s*)?["\']([^"\'\n]+)["\']', ["import nats", "from nats"]),
    P("py.nats.subscribe", "py", "consumer", "nats", r"\b(?:nc|js|nats|client|jetstream)\.(?:subscribe|pull_subscribe)\(", r'\.\w+\(\s*(?:subject\s*=\s*)?["\']([^"\'\n]+)["\']', ["import nats", "from nats"]),
    P("py.celery.sendtask", "py", "producer", "celery", r'\.send_task\(\s*["\']([^"\']+)'),
    P("py.kafka.consumer", "py", "consumer", "kafka", r"\b(?:Kafka|AIOKafka)Consumer\(", r"^\w*Consumer\(\s*" + LIT),
    P("py.kafka.subscribe", "py", "consumer", "kafka", r"\.subscribe\(\s*\[?\s*" + LIT, None, ["kafka"]),
    # non-literal topic: recorded as dynamic (the literal forms are the two rows around these)
    P("py.kafka.subscribe.dyn", "py", "consumer", "kafka", r"(?i)\b\w*consumer\w*\.subscribe\(\s*\[?\s*(?!['\"])(?:[A-Za-z_]|$)", r"^[^(]*\(\s*(?:topics\s*=\s*)?\[?\s*" + LIT, ["confluent_kafka", "aiokafka", "from kafka"]),
    P("py.kafka.send.dyn", "py", "producer", "kafka", r"(?i)\b\w*producer\w*\.(?:send|send_and_wait|produce)\((?!\s*['\"])", r"^[^(]*\(\s*" + LIT, ["confluent_kafka", "aiokafka", "from kafka"]),
    P("py.kafka.send", "py", "producer", "kafka", r"\.(?:send|send_and_wait|produce)\(\s*" + LIT, None, ["kafka"]),
    P("py.pika.publish", "py", "producer", "rabbit", r"\.basic_publish\(", r'routing_key\s*=\s*["\']([^"\']+)'),
    P("py.pika.consume", "py", "consumer", "rabbit", r"\.basic_consume\(", r'queue\s*=\s*["\']([^"\']+)'),
    P("py.pika.queuedeclare", "py", "binding", "rabbit", r"\.queue_declare\(", r'queue\s*=\s*["\']([^"\']+)'),
    P("py.redis.publish", "py", "producer", "redis", r"\.publish\(\s*" + LIT, None, ["redis"]),
    P("py.redis.publish.dyn", "py", "producer", "redis", r"\.publish\(\s*(?!['\"`])[\w.]", None, ["redis"]),
    P("py.redis.subscribe.dyn", "py", "consumer", "redis", r"\.p?subscribe\(\s*(?!['\"`])[\w.]", None, ["redis"]),
    P("py.redis.subscribe", "py", "consumer", "redis", r"\.(?:p?subscribe)\(\s*" + LIT, None, ["redis"]),
    P("py.dapr.publish", "py", "producer", "dapr", r"\.publish_event\(",
      r"""topic_name\s*=\s*['"]([^'"]+)|publish_event\(\s*[^,\n()]+,\s*['"]([^'"]+)"""),
    P("py.dapr.subscribe", "py", "consumer", "dapr", r"^\s*@\w+\.subscribe\(",
      r"""topic\s*=\s*['"]([^'"]+)|subscribe\(\s*[^,\n=]*,\s*['"]([^'"]+)""", ["dapr"]),
    P("py.dapr.subscribe.route", "py", "consumer", "dapr", TOPICKEY, None, ["dapr/subscribe"]),
    P("py.dapr.http.publish", "py", "producer", "dapr", HTTPPUB, None, ["dapr", "Dapr", "DAPR"]),
    P("py.inproc.handlers", "py", "consumer", "inproc", r"\bevents\.(\w+)\s*:\s*\[", None, ["EVENT_HANDLERS"]),
    P("py.inproc.commandhandlers", "py", "consumer", "inproc", r"^\s*commands\.(\w+)\s*:\s*\w+\s*,", None, ["COMMAND_HANDLERS"]),
    P("py.inproc.raise", "py", "producer", "inproc", r"\.events\.append\(", r"append\(\s*events\.(\w+)\(", ["events.Event"]),
    P("py.inproc.dispatch", "py", "producer", "inproc", r"\bbus\.handle\(\s*(?:commands\.(\w+))?", None, ["MessageBus", "messagebus", "bootstrap"]),
    P("py.inproc.publishfn", "py", "producer", "redis", r"(?<![\w.])publish\(\s*" + LIT, None, ["publish: Callable"]),
    # ---- TypeScript / JavaScript -----------------------------------------------------------------------
    P("ts.nest.eventpattern", "ts", "consumer", "nestmsg", r"@EventPattern\(\s*" + LIT),
    P("ts.nest.messagepattern", "ts", "consumer", "nestmsg", r"@MessagePattern\(\s*" + LIT),
    P("ts.nest.emit", "ts", "producer", "nestmsg", r"\.emit\(\s*" + LIT, None, ["@nestjs/microservices"]),
    P("ts.nest.clientsend", "ts", "producer", "nestmsg", r"\b(?:client|\w*[cC]lient)\.send\(\s*" + LIT, None, ["@nestjs/microservices"]),
    P("ts.nest.cqrs.eventshandler", "ts", "consumer", "nestcqrs", r"@EventsHandler\(\s*(\w+)"),
    P("ts.nest.cqrs.commandhandler", "ts", "consumer", "nestcqrs", r"@CommandHandler\(\s*(\w+)"),
    P("ts.nest.cqrs.saga", "ts", "binding", "nestcqrs", r"@Saga\(\)"),
    P("ts.nest.cqrs.oftype", "ts", "consumer", "nestcqrs", r"\bofType\(\s*(\w+)", None, ["@nestjs/cqrs"]),
    P("ts.nest.cqrs.sagaemit", "ts", "producer", "nestcqrs", r"\bnew\s+(\w+(?:Command|Event))\(", None, ["@Saga"]),
    P("ts.nest.cqrs.publish", "ts", "producer", "nestcqrs", r"\b(?:eventBus|commandBus)\.(?:publish|execute)\(\s*new\s+(\w+)|\.apply\(\s*new\s+(\w+)"),
    P("ts.kafkajs.subscribe", "ts", "consumer", "kafka", r"\.subscribe\(\s*\{", r"""topics?\s*:\s*\[?\s*['"`]([^'"`\n]+)""", ["kafkajs"]),
    P("ts.kafkajs.send", "ts", "producer", "kafka", r"\.(?:send|sendBatch)\(\s*\{", r"""topic\s*:\s*['"`]([^'"`\n]+)""", ["kafkajs"]),
    P("ts.amqp.sendtoqueue", "ts", "producer", "rabbit", r"\.sendToQueue\(\s*" + LIT, None, ["amqplib", "amqp-connection-manager", "amqp"]),
    P("ts.amqp.publish", "ts", "producer", "rabbit", r"\.publish\(\s*" + LIT, None, ["amqplib", "amqp-connection-manager", "amqp"]),
    P("ts.amqp.consume", "ts", "consumer", "rabbit", r"\.consume\(\s*" + LIT, None, ["amqplib", "amqp-connection-manager", "amqp"]),
    P("ts.nats.publish", "ts", "producer", "nats", r"\.publish\(\s*" + LIT, None, ["nats"]),
    P("ts.nats.subscribe", "ts", "consumer", "nats", r"\.subscribe\(\s*" + LIT, None, ["nats"]),
    P("ts.bullmq.queue", "ts", "producer", "bullmq", r"new Queue\(\s*" + LIT),
    P("ts.bullmq.worker", "ts", "consumer", "bullmq", r"new Worker\(\s*" + LIT),
    P("ts.bullmq.processor", "ts", "consumer", "bullmq", r"@Processor\(\s*" + LIT),
    P("ts.redis.publish", "ts", "producer", "redis", r"\.publish\(\s*" + LIT, None, ["ioredis", "redis"]),
    P("ts.redis.subscribe", "ts", "consumer", "redis", r"\.(?:p?subscribe)\(\s*" + LIT, None, ["ioredis", "redis"]),
    P("ts.dapr.subscribe", "ts", "consumer", "dapr", r"\.pubsub\.subscribe\(\s*[^,\n]+,\s*" + LIT),
    P("ts.dapr.subscribe.route", "ts", "consumer", "dapr", TOPICKEY, None, ["dapr/subscribe"]),
    P("ts.dapr.http.publish", "ts", "producer", "dapr", HTTPPUB, None, ["dapr", "Dapr", "DAPR"]),
    P("ts.dapr.publish", "ts", "producer", "dapr", r"\.pubsub\.publish\(\s*[^,\n]+,\s*" + LIT),
    # ---- Config-declared (Dapr declarative subscription, outbox, Drasi reaction, Kafka binding) ---------
    P("cfg.dapr.subscription", "cfg", "consumer", "dapr", r"^\s+topic:\s*['\"]?([\w./-]+)", None, ["\nkind: Subscription"]),
    P("cfg.dapr.outbox", "cfg", "producer", "dapr", r"^\s*-?\s*name:\s*outboxPublishTopic", r"value:\s*['\"]?([\w./-]+)", ["outboxPublishTopic"]),
    P("cfg.drasi.pubsub", "cfg", "producer", "dapr", r"\"topicName\"\s*:\s*\"([^\"]+)\"", None, ["PostDaprPubSub"]),
    P("cfg.dapr.kafkabinding.publish", "cfg", "producer", "kafka", r"^\s*-?\s*name:\s*publishTopic\b", r"value:\s*['\"]?([\w./-]+)", ["bindings.kafka"]),
    P("cfg.dapr.kafkabinding.topics", "cfg", "consumer", "kafka", r"^\s*-?\s*name:\s*topics\b", r"value:\s*['\"]?([\w./-]+)", ["bindings.kafka"]),
]
