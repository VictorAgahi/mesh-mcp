# booking-microservices (https://github.com/meysamhadeli/booking-microservices @ 1182f4d) -- dev

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner 663124af7a0c)
| broker / role / prod or test | sites |
| :-- | --: |
| mediatr / producer / prod | 10 |

Dynamic production sites (name not literal): 10. Max file depth 10, files deeper than 10: 0.

## Precision (from the sample)
10 of 10 real (`AddDomainEvent`, MediatR domain events).

## Recall holes (from the unmatched clusters)
- Handlers behind the project's own abstractions over MediatR (`ICommandHandler` x14, `IRequestHandler` x5, `IQueryHandler` x3) have no truth site: no consumer side is counted for this repository.
- `mediator.Send(command)` (18 lines, shared with HTTP endpoints) and `_eventDispatcher.SendAsync(..)` (5 lines) are not read.
- The README announces MassTransit/RabbitMQ, but no consumer class was found by the clusters at this SHA.

## Anchors
src/Services/Booking/src/Booking/Booking/Models/Booking.cs:24 producer
