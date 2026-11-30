"""Cold-scan patterns for this stack group. Edit only this file; one row per library idiom (see scan_truth.P)."""
from patterns_base import P, LIT

PATTERNS = [
    # ---- Java / Kotlin / Scala -------------------------------------------------------------------------
    P("java.kafka.listener", "java", "consumer", "kafka", r"@KafkaListener\b", r'topics?(?:Pattern)?\s*=\s*(?:\{\s*)?"([^"]+)"'),
    P("java.kafka.template.send", "java", "producer", "kafka", r"[kK]afkaTemplate\w*\.(?:send|sendDefault)\(", LIT),
    P("java.kafka.producerrecord", "java", "producer", "kafka", r'new ProducerRecord<[^>]*>\(\s*"([^"]+)"'),
    P("java.kafka.streams", "java", "binding", "kafka", r'\.(?:stream|table|globalTable)\(\s*"([^"]+)"', None, ["kafka.streams", "StreamsBuilder"]),
    P("java.kafka.to", "java", "binding", "kafka", r'\.to\(\s*"([^"]+)"', None, ["kafka.streams", "StreamsBuilder"]),
    P("java.rabbit.listener", "java", "consumer", "rabbit", r"@RabbitListener\b", r'queues(?:ToDeclare)?\s*=\s*(?:\{\s*)?"([^"]+)"'),
    P("java.rabbit.send", "java", "producer", "rabbit", r"(?:rabbitTemplate|amqpTemplate|RabbitTemplate)\w*\.(?:convertAndSend|send|convertSendAndReceive)\(", LIT),
    P("java.jms.listener", "java", "consumer", "jms", r"@JmsListener\b", r'destination\s*=\s*"([^"]+)"'),
    P("java.jms.send", "java", "producer", "jms", r"jmsTemplate\w*\.(?:convertAndSend|send)\(", LIT),
    P("java.scs.streamlistener", "java", "consumer", "scs", r'@StreamListener\(\s*"?([\w.\-]+)'),
    P("java.scs.input", "java", "consumer", "scs", r'@Input\(\s*"([^"]+)"'),
    P("java.scs.output", "java", "producer", "scs", r'@Output\(\s*"([^"]+)"'),
    P("java.scs.streambridge", "java", "producer", "scs", r"[sS]treamBridge\w*\.send\(", LIT),
    P("java.tram.aggregatetype", "java", "consumer", "tram", r'\b[fF]orAggregateType\(\s*(?:"([^"]+)"|\w)'),
    P("java.tram.fromchannel", "java", "consumer", "tram", r'\.fromChannel\(\s*(?:"([^"]+)"|\w)'),
    P("java.tram.commandhandler", "java", "consumer", "tram", r"@EventuateCommandHandler\b", r'channel\s*=\s*"([^"]+)"'),
    P("java.tram.to", "java", "producer", "tram", r'\.(?:to|withChannel)\(\s*(?:"([^"]+)"|\w)', None, ["CommandWithDestination", "CommandEndpointBuilder"]),
    P("java.tram.publisher", "java", "producer", "tram", r"AbstractAggregateDomainEventPublisher<|[dD]omainEventPublisher\w*\.publish\("),
    P("java.axon.eventhandler", "java", "consumer", "axon", r"@(?:EventHandler|EventSourcingHandler)\b"),
    P("java.axon.commandhandler", "java", "consumer", "axon", r"@CommandHandler\b"),
    P("java.axon.apply", "java", "producer", "axon", r"AggregateLifecycle\.apply\(|\beventGateway\.publish\(|\bcommandGateway\.send(?:AndWait)?\("),
    P("java.spring.eventlistener", "java", "consumer", "springevent", r"@(?:TransactionalEventListener|EventListener)\b"),
    P("java.spring.publishevent", "java", "producer", "springevent", r"\.publishEvent\("),
    P("java.vertx.eventbus", "java", "producer", "vertx", r"eventBus\(\)\.(?:publish|send|request)\(\s*\"([^\"]+)\""),
    # ---- Config: Spring Cloud Stream bindings ----------------------------------------------------------
    P("cfg.scs.destination", "cfg", "binding", "scs", r"^\s*destination\s*[:=]\s*([\w.\-]+)\s*$"),
    P("cfg.scs.destination.props", "cfg", "binding", "scs", r"spring\.cloud\.stream\.bindings\.[\w.\-]+\.destination\s*=\s*([\w.\-]+)"),
]
