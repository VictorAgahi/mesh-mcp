# spring-petclinic-microservices (control: expect zero production event sites)

Pinned e20f0ec1. Patterns file: `patterns_java.py`. Checked by hand on 2026-11-30.

## Result
Truth has 0 sites (any role, prod or test). Control passed.

## Proof (independent of the scanner)
`rg -il "kafka|rabbit|amqp|jms|activemq|nats|pulsar|pubsub|sqs|sns|eventbridge|spring-cloud-stream|spring-integration|StreamBridge|publishEvent|ApplicationEventPublisher|@EventListener|@KafkaListener|@RabbitListener|@JmsListener|@Async|axon|eventuate|@Incoming|@Outgoing|MessageChannel|Emitter"`
over the whole clone (java, yml, properties, xml, js): exactly one hit, `spring-petclinic-genai-service/.../VectorStoreController.java:49`,
a bare `@EventListener` on `loadVetDataToVectorStoreOnStartup(ApplicationStartedEvent)`: a Spring lifecycle callback, not messaging.

## False positive found and fixed
The old row `java.spring.eventlistener` (`@TransactionalEventListener|@EventListener`) fired on that line. A one-line regex cannot see the
parameter type (`ApplicationStartedEvent`) which sits on the next line, so a bare `@EventListener` is now ignored; only
`@TransactionalEventListener` and `@EventListener(SomeEvent.class)` (excluding Application/Context/WebServer/Availability lifecycle events) count.
Cost: in other repos a bare `@EventListener` on a real domain event is a missed Spring in-process consumer (documented gap, none in this group's corpus).

## Anchors (negative): a future run must keep finding nothing
- spring-petclinic-genai-service/src/main/java/org/springframework/samples/petclinic/genai/VectorStoreController.java:49 (lifecycle `@EventListener`, must stay unreported)
