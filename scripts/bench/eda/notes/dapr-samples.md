# dapr-samples (dapr/samples, 013a4a4)

Verified by hand (worker, TS/Python group). Polyglot: 23 C#, 9 Go, 23 Java, 41 JS, 32 TS, 29 Python, 174 YAML files; 23 files deeper
than depth 10 (max 14: node_modules-free paths under twitter-sentiment-processor/demos/javademo/... and the Java apps). ~25 independent
sample apps in one repo; most are not pub/sub (state, invoke, bindings, workflows, middleware).

## Idioms (all via Dapr; there is no direct broker client except one Confluent.Kafka producer)
Python
- publish: `DaprClient().publish_event(PUBSUB_NAME, TOPIC_NAME, json)` positional; names are env/consts, so null.
- raw HTTP publish: `requests.post(f"{dapr_url}/publish/myTopic")` (older `/v1.0/publish/<topic>` shape, no pubsub name).
- subscribe programmatic: Flask `@app.route('/dapr/subscribe')` returning `[{'pubsubname', 'topic', 'route'}]` (literal or const);
  SDK decorator `@dapr_app.subscribe(pubsub="..", topic="..")` (FastAPI, reactive-dapr-with-drasi).
JS / TS
- publish: raw HTTP `.../v1.0/publish/<pubsub>/<topic>` (axios/request); topic literal, `${topic}` template, or const.
- subscribe: Express route `/dapr/subscribe` returning `[{topic, route, pubsubname}]`; pub-sub-routing returns an EMPTY list (all commented) and uses declarative YAML instead.
- Azure Functions as subscribers: `Subscribe/index.js` returns `["myTopic"]` (old Dapr subscribe contract); route in function.json.
- output binding: `.../v1.0/bindings/topic-${op}` (bindings-knative-eventing react-form): treated as a binding, not a topic.
Config (YAML)
- declarative `kind: Subscription` (`spec.topic`): pub-sub-routing, hello-service-fabric (pubsub-raw-payload's is fully commented out).
- state store outbox: `outboxPublishPubsub` / `outboxPublishTopic` (outbox sample): the producer is a state transaction, topic only in YAML.
- Drasi `PostDaprPubSub` reaction (`topicName` in a JSON blob inside YAML): the producer is not code at all (reactive-dapr-with-drasi).
- Kafka binding components `bindings.kafka` (`topics` consumer, `publishTopic` producer): bindings-knative-eventing.
- pubsub components (`type: pubsub.redis|kafka|azure.servicebus`, `allowedTopics`) are infrastructure only, not scanned.
Other languages (other groups' files, NOT edited by me; see report): Java `@Topic(name=, pubsubName=)`, `daprClient.publishEvent(pubsub, topic, data)`;
C# `[Topic("pubsub","topic")]`, `MapGet("/dapr/subscribe")` anonymous object with `topic = "messages"`, Confluent.Kafka `producer.ProduceAsync("messages", msg)`,
Azure Function `string[] subscriptions = { "myTopic" }`; Go `s.AddTopicEventHandler(&common.Subscription{Topic: ..}, handler)`,
gin `/dapr/subscribe` returning `[]subscription{{PubSubName, Topic: "scored"}}`.

## Final numbers (truth/dapr-samples.json; includes the other groups' rows that fire here: cs.dapr.topic, java.spring.publishevent)
- prod producers 15: dapr 11 (py 3, js 4: calendar and batchReceiver dynamic, pub-sub-routing `inventory`, demo2 `scored`; outbox YAML 2 `orders`;
  Drasi YAML 2), kafka binding `publishTopic` 3, springevent 1 (mislabelled Dapr java publish)
- prod consumers 12: dapr 9 (py 5: calendar `events-topic`, 2x `@dapr_app.subscribe`, py-demo viewer null, notifications null; js 1 `batchReceived`;
  declarative YAML 2 `neworder` `inventory`; cs 1 `orders`), kafka binding `topics` 3 (all `sample`)
- bindings 0; test sites 0
- dynamic (null-name) prod sites 7: blobAddedHandler.js:78, dapr-distributed-calendar/node_controller.js:16, py-demo/provider/provider.py:35,
  py-demo/viewer/viewer-server.py:20, workflow-orderprocessing-python/services/orderprocessing/app.py:115, .../notifications/app.py:32,
  and the java publishEvent line (twitter-sentiment-processor/demos/javademo/provider/.../ApplicationController.java:53)

## Precision
27 sites (all opened, more than the 25 cap). 26 correct. 1 wrong: twitter-sentiment-processor/demos/javademo/provider/.../ApplicationController.java:53
`daprClient.publishEvent(PUBSUB, PUBSUB_TOPIC, ..)` is a real Dapr producer, but the java row `java.spring.publishevent` labels it
broker `springevent` (Spring ApplicationEventPublisher). Fix belongs in patterns_java.py (see report). Roles and literal names of the
other 26 are right.

## Recall
Independent method: `rg -il` for pubsub|publish|subscribe|topic|kafka|servicebus|redis|bus over every code file (not node_modules), then
`rg -n` for PublishEvent|publishEvent|publish_event|\.publish\(|AddTopicEventHandler|\[Topic|@Topic|subscribe\(|ProduceAsync|invoke_binding,
then read the hit files, and `rg "kind: Subscription"` plus each components/ directory. The initial table found 4 of the ~35 real pub/sub sites I count independently (27 found now plus about 8 listed below: 1 JS and the other-language misses).
Misses fixed with rows: py.dapr.publish (positional topic), py.dapr.subscribe, py.dapr.subscribe.route, py.dapr.http.publish,
ts.dapr.subscribe.route, ts.dapr.http.publish, ts.dapr.subscribe (SDK `server.pubsub.subscribe`, no hit in this repo, kept for the SDK idiom),
cfg.dapr.subscription, cfg.dapr.outbox, cfg.drasi.pubsub, cfg.dapr.kafkabinding.publish, cfg.dapr.kafkabinding.topics.
Remaining misses in my languages:
- functions-and-keda/src/javascript-function-subscriber/Subscribe/index.js:6 (`body: ["myTopic"]`, Azure Functions subscribe contract returns bare topic strings; no safe regex)
- twitter-sentiment-processor/demos/demo1/provider/app.js and demo1 provider-net/Twitter.cs: no pub/sub here (published timestamp only), correctly absent.
Remaining misses in other languages (not counted above): C# pubsub-raw-payload/src/Subscriber/Program.cs:16 (`topic = "messages"` in /dapr/subscribe),
pubsub-raw-payload/src/Publisher/Program.cs:41 (Confluent.Kafka `ProduceAsync("messages")`), functions-and-keda/.../Subscribe.cs:27 (`{ "myTopic" }`);
Go dapr-apim-integration/src/http-event-subscriber/main.go:30,34 (`AddTopicEventHandler`, topic from env `TOPIC_NAME` default `messages`) and
twitter-sentiment-processor/demos/demo2/viewer/handler.go:32 (`Topic: "scored"`); Java javademo viewer ApplicationController.java:29 (`@Topic(name = "tweets", pubsubName = PUBSUB)`).

## Blind spots
- Names behind env vars/consts (`TOPIC_NAME = os.getenv("TOPIC_NAME", "processed-tweets")`) are null on purpose; the default would give the name but is not a literal at the call.
- Dapr component YAML (`pubsub.yaml`, `scopes`, resiliency) decides which broker and which apps may publish; it is not event wiring and is not scanned. A pub/sub component name (`pubsub`, `messagebus`, `orders`) is NOT a topic and is never recorded as a name.
- Output bindings (`invoke_binding`, `/bindings/...`) are not recorded (SMTP/Kafka sinks addressed by component name).
- APIM policy `publish-to-dapr topic=...` (dapr-apim-integration/apim/policy-message.json) is an XML policy in JSON, not scanned.
- Drasi continuous queries and Knative KafkaSource YAML (bindings-knative-eventing/deploy/knative) are CRDs not matched by any row.
- Programmatic `/dapr/subscribe` rows require that literal in the file; a key named `topic` elsewhere in such a file is also matched (none here).

## Anchors
- pub-sub-routing/components/subscription.yaml:8 consumer `inventory` (declarative)
- reactive-dapr-with-drasi/services/notifications/code/main.py:346 consumer `low-stock-events` (@dapr_app.subscribe)
- dapr-distributed-calendar/python/messages.py:18 consumer `events-topic` (/dapr/subscribe route)
- twitter-sentiment-processor/demos/demo2/provider/app.js:25 producer `scored` (HTTP publish)
- outbox/resources/statestore.yaml:15 producer `orders` (state-store outbox)
