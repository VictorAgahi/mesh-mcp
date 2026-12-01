# event-driven-microservices-docker-example (https://github.com/rithinch/event-driven-microservices-docker-example @ 27d3723) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner bb5d43d00a6d)
| broker / role / prod or test | sites |
| :-- | --: |
| (no site) | 0 |

Dynamic production sites (name not literal): 0. Max file depth 7, files deeper than 10: 0.

## Precision (from the sample)
No truth site, nothing to sample.

## Recall holes (from the unmatched clusters)
- HOLE: the repository publishes and consumes RabbitMQ through `amqp-ts-async` (`exchange.send`, 4 manifests). No truth row reads it, so this repository does not count in any recall figure.

## Anchors
