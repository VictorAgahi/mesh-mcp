# cosmicpython-code (cosmicpython/code, 14c8479)

Verified by hand (worker, TS/Python group). 37 Python files, src/allocation (Architecture Patterns with Python, chapter 13 state).

## Idioms
- In-process message bus: `service_layer/messagebus.py` `MessageBus.handle(message)` dispatches on `type(message)` using two dicts
  built in `handlers.py`: `EVENT_HANDLERS = {events.X: [fn, ..]}` and `COMMAND_HANDLERS = {commands.X: fn}`; `bootstrap.py` injects them.
- Events are raised by the aggregate: `self.events.append(events.X(..))` in `domain/model.py`; the bus drains them through
  `uow.collect_new_events()`. Commands are dispatched with `bus.handle(cmd)` (flask_app.py, redis_eventconsumer.py).
- Redis pub/sub is the external edge: consumer `pubsub.subscribe("change_batch_quantity")` (redis_eventconsumer.py:17) turns a message
  into `commands.ChangeBatchQuantity`; producer `r.publish(channel, ..)` in `adapters/redis_eventpublisher.py` is injected into the
  handler `publish_allocated_event` which calls `publish("line_allocated", event)` (handlers.py:77), so the channel literal lives in
  the handler, not at the `r.publish` call.
- tests/e2e (redis_client.py): helper wrappers `subscribe_to(channel)` / `publish_message(channel, ..)` around redis-py.

## Final numbers (truth/cosmicpython-code.json)
- prod producers 8: inproc 6 (3 `events.append` raises: Allocated, OutOfStock, Deallocated; 3 `bus.handle(cmd)` dispatches, name null) and
  redis 2 (the dynamic-channel `r.publish(channel, ..)` and the literal `publish("line_allocated", ..)`)
- prod consumers 7: EVENT_HANDLERS keys 3, COMMAND_HANDLERS keys 3, redis subscribe `change_batch_quantity` 1
- bindings 0; test sites 19 (17 `bus.handle(commands.X)` inproc producers, e2e redis helper: 1 dynamic publish, 1 dynamic subscribe)
- dynamic (null-name) prod sites 4: the `r.publish` channel parameter and the 3 `bus.handle(cmd)` dispatches

## Precision
15 prod sites, all opened: 15 correct, 0 wrong. (Test sites: sampled 5, all correct.)

## Recall
Independent method: `rg` for `handle(`, `EVENT_HANDLERS`, `COMMAND_HANDLERS`, `\.publish(`, `subscribe`, `events.`, `collect_new_events`, `bus.`, then read handlers.py, model.py,
messagebus.py, redis_eventpublisher.py, redis_eventconsumer.py, flask_app.py. Initial table found 4 of the real sites (3 EVENT_HANDLERS
keys, the redis subscribe). Misses fixed: COMMAND_HANDLERS keys (`py.inproc.commandhandlers`), `events.append` raises
(`py.inproc.raise`), `bus.handle(..)` dispatches (`py.inproc.dispatch`), the dynamic-channel `r.publish` (`py.redis.publish.dyn`),
the injected `publish("line_allocated", ..)` (`py.inproc.publishfn`, gated on the literal text `publish: Callable`), the dynamic
`pubsub.subscribe(channel)` in the e2e helper (`py.redis.subscribe.dyn`). Remaining misses: none known. `reallocate` calls `allocate()` directly (not an event) so it is correctly not a site.

## Blind spots
- Handler lists are values of `EVENT_HANDLERS` (`[publish_allocated_event, add_allocation_to_read_model]`): the scanner records the event type as a consumer once per key, not once per handler function.
- `bus.handle(cmd)` with a variable (flask_app.py:19, 29; redis_eventconsumer.py:27) has a null name; the command type is built a line earlier.
- `py.inproc.publishfn` is project-specific (requires the text `publish: Callable`); the `publish` argument is wired in bootstrap.py by dependency injection, which a regex cannot follow.
- `py.inproc.raise`/`dispatch` are gated on `events.Event` / `MessageBus|messagebus|bootstrap` tokens; another in-process bus with different names would be missed.

## Anchors
- src/allocation/service_layer/handlers.py:111 consumer Allocated (EVENT_HANDLERS); :117 consumer Allocate (COMMAND_HANDLERS)
- src/allocation/entrypoints/redis_eventconsumer.py:17 consumer redis `change_batch_quantity`
- src/allocation/service_layer/handlers.py:77 producer redis `line_allocated`
- src/allocation/domain/model.py:20 producer Allocated (events.append)
