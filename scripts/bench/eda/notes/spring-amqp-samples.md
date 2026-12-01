# spring-amqp-samples (https://github.com/spring-projects/spring-amqp-samples @ eee2e80) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| rabbit / consumer / prod | 6 |
| rabbit / producer / prod | 13 |

Dynamic production sites (name not literal): 19. Max file depth 12, files deeper than 10: 25.

## Precision (from the sample)
8 of 8 real. Fixed: the single argument of `convertAndSend("Hello World")` was taken as a destination.

## Recall holes (from the unmatched clusters)
- Project senders (`sendTradeRequest`, `sendMarketData`) are wrappers, not read.

## Anchors
