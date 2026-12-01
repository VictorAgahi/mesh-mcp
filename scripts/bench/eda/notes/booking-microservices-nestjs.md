# booking-microservices-nestjs (https://github.com/meysamhadeli/booking-microservices-nestjs @ 1eeeb94) -- held-out

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner 663124af7a0c)
| broker / role / prod or test | sites |
| :-- | --: |
| nestcqrs / consumer / prod | 14 |
| nestcqrs / producer / prod | 6 |

Dynamic production sites (name not literal): 0. Max file depth 8, files deeper than 10: 0.

## Precision (from the sample)
20 of 20 sampled (all 20 production sites) are real: `@CommandHandler(X)` consumers and `commandBus.execute(new X)` producers.

## Recall holes (from the unmatched clusters)
- RabbitMQ through an in-house wrapper: `rabbitmqPublisher.publishMessage(new X(..))` (create-booking.ts:125, 14 call and definition lines in 12 files) and `consumeMessage(Type, handler)`; amqplib `channel.publish` / `channel.consume` inside `src/building-blocks/rabbitmq/`. No truth pattern reads them: recall of the truth is understated for rabbit.
- `@QueryHandler` (6): not counted, same rule as ledger L21.

## Anchors
create-booking.ts:75 producer CreateBooking; create-booking.ts:83 consumer CreateBooking
