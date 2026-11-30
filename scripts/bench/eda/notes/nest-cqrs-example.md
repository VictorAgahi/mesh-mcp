# nest-cqrs-example (kamilmysliwiec/nest-cqrs-example, 5e920b8)

Verified by hand (worker, TS/Python group). 23 TypeScript files, one bounded context (src/heroes).

## Idioms
- `@nestjs/cqrs` only, in-process. No Kafka/AMQP/Nest microservices/bullmq.
- Command: `@CommandHandler(XCommand)` (consumer); `commandBus.execute(new XCommand(..))` (producer).
- Event: `@EventsHandler(XEvent)` (consumer); `this.apply(new XEvent(..))` inside an `AggregateRoot` (producer; the event is
  published when the command handler calls `hero.commit()` after `publisher.mergeObjectContext`).
- Saga: `@Saga()` property returning an RxJS pipe: `ofType(XEvent)` = consumer of the event, `new YCommand()` returned from `map` =
  producer of a command (the event-to-command bridge).
- Queries (`@QueryHandler`, `queryBus.execute(new GetHeroesQuery())`) are deliberately NOT counted: they are request/response, not events.
- Everything is a class name literal; nothing config-driven.

## Final numbers (truth/nest-cqrs-example.json)
- prod producers 4 (KillDragonCommand execute, HeroKilledDragonEvent apply, HeroFoundItemEvent apply, DropAncientItemCommand from saga)
- prod consumers 5 (2 CommandHandler, 2 EventsHandler, 1 ofType)
- bindings 1 (the `@Saga()` marker, name null by design), test sites 0, dynamic prod sites 0

## Precision
10 opened (all sites), 10 correct, 0 wrong.

## Recall
Independent method: `rg` for every `@nestjs/cqrs` symbol (CommandHandler, EventsHandler, QueryHandler, Saga, ofType, apply, publish,
execute, CommandBus, QueryBus, EventBus, mergeObjectContext, commit) over src/, then read the saga, model, controller, one command handler.
Real event/command sites found independently: 10 (+ 2 query sites excluded on purpose). Scanner had 8 on the initial table; the 2 misses were:
the saga's `ofType(HeroKilledDragonEvent)` (name sat 4 lines below `@Saga()`, outside the window) and the saga's returned
`new DropAncientItemCommand(..)`. Fixed with rows `ts.nest.cqrs.oftype`, `ts.nest.cqrs.sagaemit`; `ts.nest.cqrs.saga` is now a `binding`.
Remaining misses: none.

## Blind spots
- Handler registration lists (`EventHandlers = [..]` arrays in index.ts, `CqrsModule`) are not read; wiring is assumed from decorators.
- `sagaemit` matches any `new *Command(` / `new *Event(` in a file that contains `@Saga`; a saga that builds a command in a helper
  is counted at the `new` site, one that dispatches through a variable would be missed.
- Class-name based, not string topics: a mesh-mcp run must key on the class name.

## Anchors
- src/heroes/events/handlers/hero-killed-dragon.handler.ts:6 consumer HeroKilledDragonEvent
- src/heroes/models/hero.model.ts:12 producer HeroKilledDragonEvent (apply)
- src/heroes/heroes.controller.ts:17 producer KillDragonCommand (commandBus.execute)
- src/heroes/sagas/heroes.sagas.ts:17 consumer HeroKilledDragonEvent (ofType), :21 producer DropAncientItemCommand
