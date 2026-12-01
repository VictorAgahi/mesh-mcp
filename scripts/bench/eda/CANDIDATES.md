# Corpus extension: candidate repositories (not cloned yet)

Goal: for each language and each messaging library or framework that mesh-mcp claims to read (docs/parser-support.md, sections 2.x and 3.x),
two repositories with different architectures. Stars, size, licence and last push were read from GitHub on 2026-11-30.
Kinds: **lib** = library or tutorial with plain API usage (literal topic names, the "ordinary" case), **app** = a real or sample application
(architecture, wrappers, DI), **multi** = one repository that covers several cells. Large repositories are cloned with a sparse checkout of
the named directories only.

Already in the corpus (16): eShop, ftgo-application, eventuate-customers-and-orders, wild-workouts (control), nest-cqrs-example,
spring-cloud-stream-samples, debezium-examples, run-aspnetcore-microservices, food-delivery-microservices, go-food-delivery-microservices,
go-coffeeshop, cosmicpython/code, digital-restaurant, sample-spring-kafka-microservices, dapr/samples, spring-petclinic-microservices (control).

Cloned 2026-12-01 (pilot, rows in corpus.json): dev = AleksK1NG/Go-CQRS-EventSourcing-Microservice, meysamhadeli/booking-microservices,
dilipsundarraj1/kafka-for-developers-using-spring-boot; held-out = meysamhadeli/booking-microservices-nestjs, ifnesi/python-kafka-microservices.

## Java

| Cell | Repository | Kind | Stars | Size | Licence | Note |
| :-- | :-- | :-- | --: | --: | :-- | :-- |
| Kafka (Spring) | dilipsundarraj1/kafka-for-developers-using-spring-boot | lib/app | 340 | <1 MB | none | producers, consumers, retry/DLQ |
| Kafka Streams | confluentinc/kafka-streams-examples | lib | 179 | 32 MB | Apache-2.0 | `stream()` / `to()` (ledger L02) |
| RabbitMQ | spring-projects/spring-amqp-samples | lib | 604 | <1 MB | none | |
| RabbitMQ | rabbitmq/rabbitmq-tutorials | multi | 6,909 | 6 MB | Apache-2.0 | Java, Python, Go, JS, C#, Rust, Kotlin in one repo |
| JMS | spring-guides/gs-messaging-jms | lib | 94 | <1 MB | Apache-2.0 | |
| JMS | apache/artemis-examples | lib | 41 | 5 MB | Apache-2.0 | many idioms |
| SQS / SNS | awspring/spring-cloud-aws | lib | 1,130 | 33 MB | Apache-2.0 | |
| SQS / SNS | thorlauridsen/spring-cloud-java-event-driven | app | 3 | <1 MB | MIT | to be read before cloning |
| Redis pub/sub | (to find) | | | | | search gave only toys |
| NATS | nats-io/nats.java | lib | 691 | 12 MB | Apache-2.0 | |
| NATS | softwaremill/OtterJet | app | 39 | 1 MB | Apache-2.0 | |
| GCP Pub/Sub | spring-guides/gs-messaging-gcp-pubsub | lib | 20 | <1 MB | Apache-2.0 | |
| GCP Pub/Sub | GoogleCloudPlatform/pubsub | lib | 271 | 2 MB | Apache-2.0 | |
| Spring events, many cells | eugenp/tutorials | multi | 37,307 | 130 MB | MIT | sparse: spring-kafka, spring-amqp, spring-jms, spring events modules |

## Kotlin (level 2, low priority)

| Cell | Repository | Kind | Note |
| :-- | :-- | :-- | :-- |
| Kafka | digital-restaurant (already in) | app | one more Kotlin repository still to find |

## Go

| Cell | Repository | Kind | Stars | Size | Licence | Note |
| :-- | :-- | :-- | --: | --: | :-- | :-- |
| Kafka | segmentio/kafka-go | lib | 8,644 | 2 MB | MIT | |
| Kafka | IBM/sarama | lib | 12,526 | 12 MB | MIT | |
| Kafka | AleksK1NG/Go-CQRS-EventSourcing-Microservice | app | 100 | <1 MB | none | last push 2022 |
| RabbitMQ | rabbitmq/amqp091-go | lib | 2,046 | 1 MB | other | |
| RabbitMQ | (go-coffeeshop, go-food-delivery already in) | app | | | | |
| NATS | nats-io/nats.go | lib | 6,822 | 5 MB | Apache-2.0 | second repository to find |
| Redis | redis/go-redis | lib | 22,294 | 23 MB | BSD-2 | |
| Redis | (to find) | app | | | | |
| SQS / SNS | awsdocs/aws-doc-sdk-examples | multi | 10,463 | 266 MB | Apache-2.0 | sparse: gov2/sqs, gov2/sns and the Java, Python, JS, C#, Rust SQS/SNS dirs |
| GCP Pub/Sub | (to find) | | | | | |

## Python

| Cell | Repository | Kind | Stars | Size | Licence | Note |
| :-- | :-- | :-- | --: | --: | :-- | :-- |
| Kafka | ifnesi/python-kafka-microservices | app | 62 | 34 MB | Apache-2.0 | |
| Kafka | confluentinc/confluent-kafka-python | lib | 528 | 21 MB | other | |
| Kafka | aio-libs/aiokafka | lib | 1,407 | 3 MB | Apache-2.0 | |
| Celery | celery/celery | lib | 29,295 | 38 MB | other | sparse: examples/ and t/ |
| Celery | saleor/saleor | app | 23,621 | 245 MB | BSD-3 | sparse: saleor/ tasks, webhooks, plugins |
| RabbitMQ | mosquito/aio-pika | lib | 1,488 | 2 MB | Apache-2.0 | |
| RabbitMQ | pika/pika | lib | 3,901 | 29 MB | BSD-3 | |
| Redis | redis/redis-py | lib | 13,668 | 17 MB | MIT | |
| NATS | nats-io/nats.py | lib | 1,271 | 8 MB | Apache-2.0 | |
| SQS / SNS | (aws-doc-sdk-examples python, sparse) | multi | | | | |
| GCP Pub/Sub | googleapis/python-pubsub | lib | 429 | 6 MB | Apache-2.0 | archived (fine for a frozen corpus) |

## TypeScript / JavaScript

| Cell | Repository | Kind | Stars | Size | Licence | Note |
| :-- | :-- | :-- | --: | --: | :-- | :-- |
| NestJS microservices | 0xb4lamx/nestjs-boilerplate-microservice | app | 634 | 2 MB | MIT | |
| NestJS microservices | nestjs/nest | multi | 77,204 | 484 MB | MIT | sparse: sample/03-microservices, 30-event-emitter, 31-graphql |
| NestJS microservices (NATS) | johnbiundo/nest-nats-sample | app | 75 | 1 MB | none | |
| NestJS CQRS | meysamhadeli/booking-microservices-nestjs | app | 301 | 2 MB | MIT | |
| NestJS CQRS | hardyscc/nestjs-cqrs-starter | app | 416 | 4 MB | none | |
| kafkajs | tulios/kafkajs | lib | 3,995 | 11 MB | MIT | |
| kafkajs, real app | (to find) | app | | | | |
| amqplib / RabbitMQ | rithinch/event-driven-microservices-docker-example | app | 283 | <1 MB | MIT | JavaScript |
| BullMQ | taskforcesh/bullmq | lib | 9,642 | 409 MB | MIT | sparse: src/, tests excluded |
| BullMQ | novuhq/novu | app | 40,443 | 524 MB | other | sparse: apps/api, apps/worker, libs/application-generic |
| Event bus / Redis | medusajs/medusa | app | 37,528 | 906 MB | other | sparse: packages/modules/event-bus-* |
| Job queue / pubsub | vendurehq/vendure | app | 8,628 | 187 MB | other | sparse: packages/job-queue-plugin, core/src/event-bus |
| NATS | johnbiundo/nest-nats-sample | app | 75 | 1 MB | none | (same repository as above) |
| MQTT, Pulsar, Azure Service Bus, SQS/SNS, Redis, Kinesis, EventBridge | (to find) | | | | | search gave only toys: see below |

## C#

| Cell | Repository | Kind | Stars | Size | Licence | Note |
| :-- | :-- | :-- | --: | --: | :-- | :-- |
| MassTransit | meysamhadeli/booking-microservices | app | 1,412 | 27 MB | MIT | |
| MassTransit | MassTransit/MassTransit | lib | 7,813 | 53 MB | Apache-2.0 | sparse: samples |
| MassTransit, many brokers | phongnguyend/Practical.CleanArchitecture | app | 2,466 | 76 MB | MIT | |
| NServiceBus | mauroservienti/all-our-aggregates-are-wrong-demos | app | 239 | 1 MB | MIT | |
| NServiceBus | jbogard/NServiceBus.MessageRouting | lib | 43 | 1 MB | MIT | |
| Azure Service Bus | welissonArley/MyRecipeBook | app | 84 | 15 MB | none | found by search, read before cloning |
| Kafka | confluentinc/confluent-kafka-dotnet | lib | 279 | 8 MB | Apache-2.0 | |
| Kafka + Rabbit samples | oskardudycz/EventSourcing.NetCore | app | 3,687 | 102 MB | CC-BY-SA-4.0 | sparse |
| In-process events (MediatR, outbox) | kgrzybek/modular-monolith-with-ddd | app | 14,165 | 8 MB | MIT | |
| In-process events (MediatR) | jasontaylordev/CleanArchitecture | app | 20,744 | 9 MB | MIT | |

## Rust

| Cell | Repository | Kind | Stars | Size | Licence |
| :-- | :-- | :-- | --: | --: | :-- |
| rdkafka | fede1024/rust-rdkafka | lib | 2,020 | 2 MB | MIT |
| Redis queue | svix/svix-webhooks | app | 3,506 | 22 MB | MIT |

## Holes after this search (cells with fewer than two verified candidates)

Java Redis; Kotlin; Go NATS (second), Go Redis (app), Go SQS/SNS, Go GCP Pub/Sub; Python SQS/SNS (outside the multi repository), Python Redis (app);
TypeScript Redis, MQTT, Pulsar, Azure Service Bus, SQS/SNS, Kinesis, EventBridge, kafkajs (real app); C# Azure Service Bus (second).
The keyword search returns tutorials and toys for these; the next step is a manual pass over the libraries' own "used by" lists.
