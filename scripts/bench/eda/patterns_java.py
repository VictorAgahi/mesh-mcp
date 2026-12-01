"""Cold-scan patterns for this stack group. Edit only this file; one row per library idiom (see scan_truth.P).

Conventions of this file:
  - A name is taken only from a string literal; `${...}` / `#{...}` placeholders are config-driven, so they stay null.
  - requires=[...] gates a row on a library marker in the same file (cheap import/type check).
  - Config rows (cfg.*) use role "binding": a destination declared in yaml/properties. The direction (in/out) is
    carried by the pattern id, because the scanner is line based and cannot read a parent key.
  - Spring Cloud Stream functional beans (Function/Consumer/Supplier) have no literal name: the destination lives in
    the cfg rows. Function is emitted twice (consumer + producer), Consumer once, Supplier once.
"""
from patterns_base import P, LIT

# literal that is not a ${placeholder}
S = r'"((?!\$\{|#\{)[^"\n]+)"'
# first literal argument (possibly on the next line), as a window regex
ARG1 = r'\(\s*' + S
# a template variable that is not rabbit/jms/rest (KafkaTemplate under any variable name)
KT = r"\b(?!rabbit|amqp|jms|rest|jdbc|redis|mongo|ldap)\w*[tT]emplate\w*"
FN = r"^\s*(?:@Bean\s+)?(?:public\s+|protected\s+|static\s+|final\s+)*"
DEST = r"destination\s*[:=]\s*['\"]?((?!\$)[^\s'\"#]+)"
KEYNAME = (r"^[^\n]*\n(?:(?![ \t]*[\w.\-|]+-(?:in|out)-\d+\s*:)[^\n]*\n){0,2}?[ \t]+destination\s*:\s*"
           r"['\"]?((?!\$)[^\s'\"#]+)")

PATTERNS = [
    # ---- Kafka ------------------------------------------------------------------------------------------
    P("java.kafka.listener", "java", "consumer", "kafka", r"@KafkaListener\b", r'topics?(?:Pattern)?\s*=\s*(?:\{\s*)?' + S),
    P("java.kafka.template.send", "java", "producer", "kafka", KT + r"\.(?:send|sendDefault)\(", r"^\w+\.(?:send|sendDefault)" + ARG1, ["KafkaTemplate", "KafkaOperations"]),
    P("java.kafka.template.defaulttopic", "java", "binding", "kafka", r'\.setDefaultTopic\(\s*' + S, None, ["KafkaTemplate"]),
    P("java.kafka.producerrecord", "java", "producer", "kafka", r"new ProducerRecord\s*<.*>\s*\(\s*(?:" + S + r"|\w)"),
    P("java.kafka.consumer.subscribe", "java", "consumer", "kafka", r"\b\w*[cC]onsumer\w*\.subscribe\(\s*(?:(?:Collections\.singletonList|Collections\.singleton|Arrays\.asList|List\.of|Set\.of)\(\s*)?(?:" + S + r"|[A-Za-z_])", None, ["KafkaConsumer"]),
    P("java.kafka.streams.source", "java", "consumer", "kafka", r"\.\s*(?:<[^>]*>\s*)?(?:stream|table|globalTable)\((?!\s*\))", r"^\.[^(]*\(\s*" + S, ["StreamsBuilder"]),
    P("java.kafka.streams.sink", "java", "producer", "kafka", r"\.(?:to|through)\((?!\s*\))(?:\s*[A-Za-z_\"]|\s*$)", r"^\.[^(]*\(\s*" + S, ["StreamsBuilder", "KStream"]),
    P("java.kafka.topic.declare", "java", "binding", "kafka", r'TopicBuilder\.name\(\s*"((?!\$\{)[^"\n]+)"'),
    P("java.kafka.flink.source", "java", "consumer", "kafka", r"\.setTopics\(\s*(?:" + S + r"|[A-Za-z_])", None, ["KafkaSource"]),
    P("java.kafka.flink.sink", "java", "producer", "kafka", r"\.setTopic\(\s*(?:" + S + r"|[A-Za-z_])", None, ["KafkaSink", "KafkaRecordSerializationSchema"]),
    P("java.kafka.spark.subscribe", "java", "consumer", "kafka", r"ConsumerStrategies\.Subscribe\(\s*(?:" + S + r"|[A-Za-z_])"),
    # thorntail / cdi kafka extension: @Consumer(topics = "...")
    P("java.kafka.cdi.consumer", "java", "consumer", "kafka", r"@Consumer\(\s*topics\s*=\s*(?:" + S + r"|\w)", None, ["KafkaConfig", "kafka"]),
    # ---- RabbitMQ / JMS ---------------------------------------------------------------------------------
    # core NATS and JetStream client; `request` (request-reply) is not counted
    P("java.nats.publish", "java", "producer", "nats", r"\.(?:publish|publishAsync)\(", r"^\.\w+" + ARG1, ["io.nats."]),
    P("java.nats.subscribe", "java", "consumer", "nats", r"\.subscribe\(", r"^\.\w+" + ARG1, ["io.nats."]),
    P("java.rabbit.listener", "java", "consumer", "rabbit", r"@RabbitListener\b", r'queues(?:ToDeclare)?\s*=\s*(?:\{\s*)?' + S),
    P("java.rabbit.send", "java", "producer", "rabbit", r"\b(?!kafka|jms|rest|jdbc|redis|mongo)\w*[tT]emplate\w*\.(?:convertAndSend|send|convertSendAndReceive)\(", r"^\w+\.(?:convertAndSend|send|convertSendAndReceive)" + ARG1 + r"\s*,", ["RabbitTemplate", "AmqpTemplate"]),
    P("java.jms.listener", "java", "consumer", "jms", r"@JmsListener\b", r'destination\s*=\s*' + S),
    P("java.jms.send", "java", "producer", "jms", r"jmsTemplate\w*\.(?:convertAndSend|send)\(", r"^\w+\.(?:convertAndSend|send)" + ARG1),
    # ---- Spring Cloud Stream: annotation model + StreamBridge -------------------------------------------
    P("java.scs.streamlistener", "java", "consumer", "scs", r'@StreamListener\b(?:\(\s*"?([\w.\-]+))?'),
    P("java.scs.input", "java", "consumer", "scs", r'@Input\(\s*"([^"]+)"'),
    P("java.scs.output", "java", "producer", "scs", r'@Output\(\s*"([^"]+)"'),
    P("java.scs.sendto", "java", "producer", "scs", r'@SendTo\(\s*"([^"]+)"', None, ["cloud.stream", "@StreamListener"]),
    P("java.scs.source.send", "java", "producer", "scs", r"\.output\(\)\.send\(", None, ["EnableBinding", "cloud.stream"]),
    P("java.scs.sendto.header", "java", "producer", "scs", r'"spring\.cloud\.stream\.sendto\.destination"\s*,\s*"([^"]+)"'),
    P("java.scs.streambridge", "java", "producer", "scs", r"\b\w*[bB]ridge\w*\.send\(|getStreamBridge\(\)\.send\(", r"^[\w()]+\.send" + ARG1, ["StreamBridge"]),
    # ---- Spring Cloud Stream: functional beans (names live in yaml/properties, see cfg rows) -------------
    P("java.scs.fn.consumer", "java", "consumer", "scs", FN + r"(?:Consumer|BiConsumer)\s*<.*>\s+\w+\s*\(", None, ["@Bean"]),
    P("java.scs.fn.supplier", "java", "producer", "scs", FN + r"Supplier\s*<.*>\s+\w+\s*\(", None, ["@Bean"]),
    P("java.scs.fn.function.in", "java", "consumer", "scs", FN + r"(?:Function|BiFunction)\s*<.*>\s+\w+\s*\(", None, ["@Bean"]),
    P("java.scs.fn.function.out", "java", "producer", "scs", FN + r"(?:Function|BiFunction)\s*<.*>\s+\w+\s*\(", None, ["@Bean"]),
    # kotlin forms: fun x(): (A) -> B  |  fun x(): Function<A, B>
    P("java.scs.fn.kt.consumer", "java", "consumer", "scs",
      r"\bfun\s+\w+\([^)]*\)\s*:\s*(?:\([^)]*\)\s*->\s*Unit\b|(?:java\.util\.function\.)?(?:Bi)?Consumer\s*<)", None, ["@Bean"]),
    P("java.scs.fn.kt.supplier", "java", "producer", "scs",
      r"\bfun\s+\w+\([^)]*\)\s*:\s*(?:\(\)\s*->|(?:java\.util\.function\.)?Supplier\s*<)", None, ["@Bean"]),
    P("java.scs.fn.kt.function.in", "java", "consumer", "scs",
      r"\bfun\s+\w+\([^)]*\)\s*:\s*(?:\([^)]+\)\s*->\s*(?!Unit\b)|(?:java\.util\.function\.)?(?:Bi)?Function\s*<)", None, ["@Bean"]),
    P("java.scs.fn.kt.function.out", "java", "producer", "scs",
      r"\bfun\s+\w+\([^)]*\)\s*:\s*(?:\([^)]+\)\s*->\s*(?!Unit\b)|(?:java\.util\.function\.)?(?:Bi)?Function\s*<)", None, ["@Bean"]),
    # ---- Eventuate Tram (events, commands, sagas) -------------------------------------------------------
    P("java.tram.aggregatetype", "java", "consumer", "tram", r'\b[fF]orAggregateType\(\s*(?:"([^"]+)"|\w)'),
    P("java.tram.fromchannel", "java", "consumer", "tram", r'\.fromChannel\(\s*(?:"([^"]+)"|\w)'),
    P("java.tram.commandhandler", "java", "consumer", "tram", r"@EventuateCommandHandler\b", r'channel\s*=\s*"([^"]+)"'),
    P("java.tram.to", "java", "producer", "tram", r'\.(?:to|withChannel)\(\s*(?:"([^"]+)"|\w)', None, ["CommandWithDestination", "CommandEndpointBuilder"]),
    # annotation-style saga proxy: declares the command channel (the .to(...) in the operation is the producer)
    P("java.tram.sagaproxy", "java", "binding", "tram", r'@SagaParticipantProxy\b(?:\(\s*channel\s*=\s*(?:"([^"]+)"|\w))?'),
    P("java.tram.publisher.class", "java", "producer", "tram", r"extends\s+AbstractAggregateDomainEventPublisher<"),
    P("java.tram.publisher", "java", "producer", "tram", r"\b\w*(?:[dD]omain|[aA]ggregate)\w*[eE]ventPublisher\w*\.publish\("),
    P("java.tram.messageproducer", "java", "producer", "tram", r"\b\w*[mM]essageProducer\w*\.send\(\s*(?:" + S + r"|\w)", None, ["io.eventuate"]),
    # ---- Axon -------------------------------------------------------------------------------------------
    P("java.axon.eventhandler", "java", "consumer", "axon", r"@(?:EventHandler|SagaEventHandler)\b", None, ["org.axonframework"]),
    P("java.axon.eventsourcing", "java", "consumer", "axon", r"@EventSourcingHandler\b", None, ["org.axonframework"]),
    P("java.axon.commandhandler", "java", "consumer", "axon", r"@CommandHandler\b", None, ["org.axonframework"]),
    P("java.axon.apply", "java", "producer", "axon", r"AggregateLifecycle\.apply\(|(?<![.\w])apply\(\s*(?:new\s+)?[A-Z]\w*\s*\(", None, ["AggregateLifecycle"]),
    P("java.axon.gateway", "java", "producer", "axon", r"\b\w*(?:[gG]ateway|[eE]ventBus)\w*\.(?:send|sendAndWait|publish)\(", None, ["org.axonframework"]),
    # ---- Spring in-process events (lifecycle events are not messaging) -----------------------------------
    # bare `@EventListener` is skipped on purpose: the event type is in the parameter, so a lifecycle listener
    # (ApplicationReadyEvent...) cannot be told from a domain listener on one line; only explicit forms count
    P("java.spring.eventlistener", "java", "consumer", "springevent",
      r"@TransactionalEventListener\b|@EventListener\s*\(\s*(?:classes\s*=\s*)?\{?\s*(?!(?:Application|Context|WebServer|Availability)\w*Event)\w+(?:\.\w+)*\.class"),
    P("java.spring.publishevent", "java", "producer", "springevent", r"\.publishEvent\("),
    # ---- Vert.x -----------------------------------------------------------------------------------------
    P("java.vertx.eventbus", "java", "producer", "vertx", r"eventBus\(\)\.(?:publish|send|request)\(\s*" + S),
    P("java.vertx.consumer", "java", "consumer", "vertx", r"eventBus\(\)\.(?:consumer|localConsumer)(?:<[^>]*>)?\(\s*" + S),
    # ---- SmallRye Reactive Messaging / Quarkus (channel names; topics are in the cfg rows) ----------------
    P("java.smallrye.incoming", "java", "consumer", "smallrye", r'@Incoming\(\s*(?:"([^"]+)"|\w)'),
    P("java.smallrye.outgoing", "java", "producer", "smallrye", r'@Outgoing\(\s*(?:"([^"]+)"|\w)'),
    P("java.smallrye.channel", "java", "binding", "smallrye", r'@Channel\(\s*(?:"([^"]+)"|\w)'),
    P("java.smallrye.emitter.send", "java", "producer", "smallrye", r"\b\w*[eE]mitter\w*\.send\(", None, ["Emitter<"]),
    # ---- Debezium: outbox (CDI Event<ExportedEvent>), embedded engine, quarkus capturing -------------------
    P("java.debezium.outbox.fire", "java", "producer", "outbox", r"\b\w*[eE]vent\w*\.fire\(", None, ["ExportedEvent"]),
    P("java.debezium.outbox.aggregatetype", "java", "binding", "outbox", r"\bString\s+getAggregateType\(\)", r'return\s+"([^"]+)"', ["ExportedEvent"]),
    P("java.debezium.engine", "java", "consumer", "debezium", r"DebeziumEngine\.create\("),
    P("java.debezium.observes", "java", "consumer", "debezium", r"@Observes\s+(?!@|Startup|Shutdown)\w+", None, ["io.debezium"]),
    P("java.debezium.capturing", "java", "consumer", "debezium", r"@Capturing\b", r'destination\s*=\s*"([^"]+)"'),
    # ---- other brokers fed by debezium examples --------------------------------------------------------
    P("java.pulsar.producer", "java", "producer", "pulsar", r"\.newProducer\(", None, ["pulsar"]),
    P("java.pulsar.consumer", "java", "consumer", "pulsar", r"\.newConsumer\(", None, ["pulsar"]),
    P("java.kinesis.put", "java", "producer", "kinesis", r"new PutRecords?Request\(", None, ["kinesis"]),
    # camel: only broker endpoints (kafka:topic, rabbitmq:exchange ...); direct:/smtp:/log: plumbing is not messaging
    P("java.camel.from", "java", "consumer", "camel", r'\bfrom\(\s*"(?:kafka|rabbitmq|amqp|jms|activemq|nats|pulsar|aws2-sqs|aws2-kinesis):([^"?]*)'),
    P("java.camel.to", "java", "producer", "camel", r'\.to(?:D)?\(\s*"(?:kafka|rabbitmq|amqp|jms|activemq|nats|pulsar|aws2-sqs|aws2-sns|aws2-kinesis):([^"?]*)'),
    # ---- Config: Spring Cloud Stream bindings (role binding, direction in the pattern id) ---------------
    # key line followed by `destination:` within 3 lines (nested yaml, or `spring.cloud.stream.bindings.x-in-0:`)
    P("cfg.scs.in.key", "cfg", "binding", "scs", r"^\s*(?:spring\.cloud\.stream\.bindings\.)?[\w\-|]+-in-\d+\s*:\s*$", KEYNAME),
    P("cfg.scs.out.key", "cfg", "binding", "scs", r"^\s*(?:spring\.cloud\.stream\.bindings\.)?[\w\-|]+-out-\d+\s*:\s*$", KEYNAME),
    # single line: `x-in-0.destination: v` (flat yaml) / `spring.cloud.stream.bindings.x-in-0.destination=v` (properties)
    P("cfg.scs.in.dotted", "cfg", "binding", "scs", r"\b[\w\-]+-in-\d+\.destination\s*[:=]", DEST),
    P("cfg.scs.out.dotted", "cfg", "binding", "scs", r"\b[\w\-]+-out-\d+\.destination\s*[:=]", DEST),
    # legacy default binding names (nested yaml `input:` / `output:` key; may also hit the kafka-streams settings block)
    P("cfg.scs.in.legacykey", "cfg", "binding", "scs", r"^\s*input\s*:\s*$", KEYNAME, ["stream"]),
    P("cfg.scs.out.legacykey", "cfg", "binding", "scs", r"^\s*output\s*:\s*$", KEYNAME, ["stream"]),
    P("cfg.scs.in.legacy", "cfg", "binding", "scs", r"bindings\.input\.destination\s*[:=]", DEST),
    P("cfg.scs.out.legacy", "cfg", "binding", "scs", r"bindings\.output\.destination\s*[:=]", DEST),
    # ---- Config: SmallRye Reactive Messaging channel -> topic -------------------------------------------
    P("cfg.smallrye.in.topic", "cfg", "binding", "smallrye", r"^\s*mp\.messaging\.incoming\.[\w\-.]+?\.topic\s*=", r"topic\s*=\s*((?!\$)[^\s#]+)"),
    P("cfg.smallrye.out.topic", "cfg", "binding", "smallrye", r"^\s*mp\.messaging\.outgoing\.[\w\-.]+?\.topic\s*=", r"topic\s*=\s*((?!\$)[^\s#]+)"),
    # ---- Config: Axon over AMQP (digital-restaurant): exchange + saga queue, config-driven in code ----------
    P("cfg.axon.amqp.exchange", "cfg", "binding", "rabbit", r"^\s*amqp\s*:\s*$", r"^[^\n]*\n[ \t]+exchange\s*:\s*((?!\$)[^\s#]+)", ["axon"]),
    P("cfg.rabbit.sagaqueue", "cfg", "binding", "rabbit", r"^\s*sagaqueue\s*:", r"sagaqueue\s*:\s*((?!\$)[^\s#]+)"),
]
