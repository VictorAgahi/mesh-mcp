# amqp091-go (https://github.com/rabbitmq/amqp091-go @ 1ef0b46) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| rabbit / binding / test | 8 |
| rabbit / consumer / prod | 6 |
| rabbit / consumer / test | 52 |
| rabbit / producer / prod | 4 |
| rabbit / producer / test | 85 |

Dynamic production sites (name not literal): 10. Max file depth 3, files deeper than 10: 0.

## Precision (from the sample)
8 of 8 sampled are real calls. Three log strings had been taken as queue names (fixed: only the first argument of `Consume` is a name).

## Recall holes (from the unmatched clusters)
- Most sites live under `_examples/`; `PublishWithDeferredConfirm` is not read.

## Anchors
