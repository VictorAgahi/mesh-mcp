# aio-pika (https://github.com/mosquito/aio-pika @ ff973dc) -- held-out

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| rabbit / binding / prod | 2 |
| rabbit / binding / test | 2 |
| rabbit / consumer / prod | 1 |
| rabbit / producer / prod | 1 |

Dynamic production sites (name not literal): 2. Max file depth 6, files deeper than 10: 0.

## Precision (from the sample)
2 of 2 are the library's own `basic_publish` / `basic_consume` internals.

## Recall holes (from the unmatched clusters)
- The aio-pika public API (`exchange.publish`, `queue.consume`, `queue.iterator`) has no truth row, so the documentation examples are invisible to the truth: its figures understate real sites and mesh-mcp 'extra' rows here are not false positives.

## Anchors
