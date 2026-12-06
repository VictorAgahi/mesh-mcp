# kafka-for-developers-using-spring-boot (https://github.com/dilipsundarraj1/kafka-for-developers-using-spring-boot @ c617a03) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner 663124af7a0c)
| broker / role / prod or test | sites |
| :-- | --: |
| kafka / binding / prod | 1 |
| kafka / consumer / prod | 3 |
| kafka / producer / prod | 5 |
| kafka / producer / test | 9 |

Dynamic production sites (name not literal): 6. Max file depth 9, files deeper than 10: 0.

## Precision (from the sample)
7 of 8 real. The one `no`: `new ProducerRecord<>` (LibraryEventProducer.java:81) is the record later passed to `send` (line 59), so one logical send counts twice. A commented-out `//@KafkaListener` was also counted by the first scan (fixed: comment lines are skipped).

## Recall holes (from the unmatched clusters)
- `DeadLetterPublishingRecoverer` (LibraryEventsConsumerConfig.java:55) publishes to retry/DLT topics chosen in code: not read.
- `new ConsumerRecord<>` (RetryScheduler.java:51) is a replay of a stored record, not a consumer.

## Anchors
library-events-consumer/.../LibraryEventsConsumer.java:20 consumer library-events
