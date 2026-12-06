# CleanArchitecture (https://github.com/jasontaylordev/CleanArchitecture @ cee5565) -- held-out

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| mediatr / consumer / prod | 1 |
| mediatr / producer / prod | 2 |

Dynamic production sites (name not literal): 1. Max file depth 7, files deeper than 10: 0.

## Precision (from the sample)
3 of 3 real (MediatR notification handler, `AddDomainEvent`, `_mediator.Publish`).

## Recall holes (from the unmatched clusters)
- `IRequestHandler` (13): MediatR requests are not counted as events by the truth.

## Anchors
