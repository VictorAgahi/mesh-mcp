# aiokafka (https://github.com/aio-libs/aiokafka @ b0dcd9e) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| kafka / consumer / prod | 5 |
| kafka / consumer / test | 95 |
| kafka / producer / prod | 8 |
| kafka / producer / test | 86 |

Dynamic production sites (name not literal): 5. Max file depth 5, files deeper than 10: 0.

## Precision (from the sample)
8 of 8 real. Fixed from this sample and the comparison: a bootstrap server or group id taken as topic, and a literal topic on the next line recorded as dynamic.

## Recall holes (from the unmatched clusters)
- Wrappers such as `send_one` and benchmark helpers are not read.

## Anchors
