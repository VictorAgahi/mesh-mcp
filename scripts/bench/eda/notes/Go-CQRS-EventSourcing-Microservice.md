# Go-CQRS-EventSourcing-Microservice (https://github.com/AleksK1NG/Go-CQRS-EventSourcing-Microservice @ 5d78a3f) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner 663124af7a0c)
| broker / role / prod or test | sites |
| :-- | --: |
| kafka / consumer / prod | 2 |
| kafka / producer / prod | 5 |

Dynamic production sites (name not literal): 7. Max file depth 6, files deeper than 10: 0.

## Precision (from the sample)
7 of 7 real kafka-go client constructions. The first scan gave 33: 26 rows were type mentions (`r *kafka.Reader` in signatures, struct fields), fixed in `go.kafkago.*`.

## Recall holes (from the unmatched clusters)
- Sites are client constructions, not message sends: the real publish/consume calls go through wrappers (`PublishMessage` pkg/es/kafka_eventbus.go:44, `ConsumeTopicWithErrGroup` internal/app/app.go:162). No truth pattern reads them.
- `RaiseEvent` (pkg/es/aggregate.go) is event-sourcing state application, not messaging.

## Anchors
pkg/kafka/consumer_group.go:44 consumer; pkg/kafka/writer.go:11 producer
