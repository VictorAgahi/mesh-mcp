# nats.java (https://github.com/nats-io/nats.java @ 6d665af) -- held-out

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| nats / consumer / prod | 89 |
| nats / consumer / test | 439 |
| nats / producer / prod | 106 |
| nats / producer / test | 362 |

Dynamic production sites (name not literal): 122. Max file depth 10, files deeper than 10: 0.

## Precision (from the sample)
Of 8 sampled rows judged before the javadoc fix, 5 were real and 3 were Javadoc lines (now skipped). Not re-sampled after the fix. This is the client library itself: most sites are under examples/ and src/.

## Recall holes (from the unmatched clusters)
- No Java NATS row existed before this batch (0 sites). `request` (request-reply) is not counted. Remaining `publish` / `subscribe` clusters include the library's own method declarations.

## Anchors
