# Multi-repository A/B task set (frozen before any run; M3, M4 added for backlog 14)

Two read-only questions whose answer needs several repositories of one workspace, judged by exact set equality
(`tasks.py check`; a partial answer fails). Truth: sources read and searched at the pinned commit, without mesh-mcp.
The level 2 pilot of M1 and M2 is in `RESULTS.md`. `tasks-9.0/` is a separate frozen set and is not touched.

M1 and M2 are the level 2 pilot set of `docs/dev/vision.md` (`--arms C --reps 3` = 6 runs, instructions arm,
no tool named in a prompt; the measure is whether the agent called MeshMCP). Level 3 can reuse them. M3 and M4 are the
same two questions asked by behaviour, naming no event class (backlog 14, below); `prepare --tasks` picks the set.

## Workspace and limits

One workspace, `eshop/`: the 20 directories of `src/` of public `dotnet/eShop` at
`3c6e531a6063676ece317644f72172fb42a935b3`, each turned by `tasks.py prepare` into its own git repository
(`Basket.API`, `Catalog.API`, `Ordering.API`, `Ordering.Domain`, `Ordering.Infrastructure`, `OrderProcessor`,
`PaymentProcessor`, `WebApp`, `Webhooks.API`, `EventBus`, `EventBusRabbitMQ`, ...). eShop is a monorepo: **this is a
split, not a system that is natively one repository per service**, and the question is whether an agent finds a flow
across repositories, not whether it copes with polyrepo build tooling (the solution files, `Directory.*.props` and
`tests/` at the upstream root are not in any split repository).

**Why eShop.** It is not used in `tasks-9.0`, and its typed in-house event bus is a documented gap of MeshMCP
(`docs/eda-known-limits.md` L07, `docs/eda-support-matrix.md`: "not read"), so no extraction fix was written
against it. It is in the event benchmark corpus (as a measured gap), so it is not a held-out repository.

**Trace to the upstream commit.** Each split repository has one commit, with fixed identity and date, whose message is
`split of eShop src/<Dir> at <upstream sha>`, and whose tree is by construction identical to the upstream tree
`<upstream sha>:src/<Dir>`: `prepare` asserts that equality (`git rev-parse HEAD^{tree}` against
`git rev-parse <sha>:src/<Dir>`) and then that every split commit equals `SPLIT_COMMITS` in `tasks.py` (a function
of the tree, the message and the fixed identity, so the same on every machine). No upstream history is carried over.
`run.py` resets and checks each child at that pinned commit.

Other limits: lookup questions only; two tasks and three repetitions are an indication, not a savings figure; the
index is cold at each B or C run; every arm can run `Bash`, so check each row's `outside_paths` (relative to the
workspace) and the transcripts before trusting a success (the checker is outside the workspace but readable).

## Tasks

Answers are one line per item, normalised (case, backticks, bullets). Both tasks are multi-repository.

### M1: the event chain after the grace period (the one MeshMCP may lose)

Expected (5 lines):

```
Ordering.API OrderStatusChangedToAwaitingValidationIntegrationEvent
Catalog.API OrderStockConfirmedIntegrationEvent
Ordering.API OrderStatusChangedToStockConfirmedIntegrationEvent
PaymentProcessor OrderPaymentSucceededIntegrationEvent
Ordering.API OrderStatusChangedToPaidIntegrationEvent
```

Derivation, paths relative to the workspace (`<Dir>/<path in the upstream src/<Dir>>`):

1. Start: `OrderProcessor/Services/GracePeriodManagerService.cs:56,60` builds and publishes `GracePeriodConfirmedIntegrationEvent`.
   Not listed (starting event). `Ordering.API/Extensions/Extensions.cs:57` subscribes to it.
2. `Ordering.API/Application/IntegrationEvents/EventHandling/GracePeriodConfirmedIntegrationEventHandler.cs:19,28` sends
   `SetAwaitingValidationOrderStatusCommand`; `Ordering.API/Application/Commands/SetAwaitingValidationOrderStatusCommandHandler.cs:27-28`
   calls `Order.SetAwaitingValidationStatus()` and `SaveEntitiesAsync`; `Ordering.Domain/AggregatesModel/OrderAggregate/Order.cs:97-101`
   adds `OrderStatusChangedToAwaitingValidationDomainEvent` when the status is `Submitted`;
   `Ordering.Infrastructure/OrderingContext.cs:45,53` dispatches domain events;
   `Ordering.API/Application/DomainEventHandlers/OrderStatusChangedToAwaitingValidationDomainEventHandler.cs:33-34` saves
   `OrderStatusChangedToAwaitingValidationIntegrationEvent`, published by `Ordering.API/Application/Behaviors/TransactionBehavior.cs:52`
   and `Ordering.API/Application/IntegrationEvents/OrderingIntegrationEventService.cs:24`. Item 1 (publisher `Ordering.API`).
3. `Catalog.API/Extensions/Extensions.cs:32` subscribes; `Catalog.API/IntegrationEvents/EventHandling/OrderStatusChangedToAwaitingValidationIntegrationEventHandler.cs:28-29`
   publishes `OrderStockRejectedIntegrationEvent` if some item lacks stock, else `OrderStockConfirmedIntegrationEvent`
   (published at `Catalog.API/IntegrationEvents/CatalogIntegrationEventService.cs:18`). Stock is assumed: item 2
   (`OrderStockRejectedIntegrationEvent` is not listed).
4. `Ordering.API/Extensions/Extensions.cs:58` subscribes; `.../EventHandling/OrderStockConfirmedIntegrationEventHandler.cs:12,21` sends
   `SetStockConfirmedOrderStatusCommand`; `.../Commands/SetStockConfirmedOrderStatusCommandHandler.cs:30-31`;
   `Ordering.Domain/.../Order.cs:106-110` adds `OrderStatusChangedToStockConfirmedDomainEvent` (status `AwaitingValidation`);
   `.../DomainEventHandlers/OrderStatusChangedToStockConfirmedDomainEventHandler.cs:30-31` saves
   `OrderStatusChangedToStockConfirmedIntegrationEvent`. Item 3.
5. `PaymentProcessor/Program.cs:6` subscribes; `PaymentProcessor/IntegrationEvents/EventHandling/OrderStatusChangedToStockConfirmedIntegrationEventHandler.cs:21-32`
   publishes `OrderPaymentSucceededIntegrationEvent` when `PaymentOptions.PaymentSucceeded` (`PaymentProcessor/appsettings.json:15`
   is `true`; the prompt states the assumption), else `OrderPaymentFailedIntegrationEvent`. Item 4.
6. `Ordering.API/Extensions/Extensions.cs:61` subscribes; `.../OrderPaymentSucceededIntegrationEventHandler.cs:12,21` sends
   `SetPaidOrderStatusCommand`; `.../Commands/SetPaidOrderStatusCommandHandler.cs:30-31`; `Ordering.Domain/.../Order.cs:117-121` adds
   `OrderStatusChangedToPaidDomainEvent` (status `StockConfirmed`); `.../DomainEventHandlers/OrderStatusChangedToPaidDomainEventHandler.cs:32-39`
   saves `OrderStatusChangedToPaidIntegrationEvent`. Item 5.
7. End: the subscribers of that event do not publish. `Catalog.API/IntegrationEvents/EventHandling/OrderStatusChangedToPaidIntegrationEventHandler.cs`
   only removes stock; `WebApp` and `Webhooks.API` handlers publish nothing. Exhaustive check: `git grep -l -E 'PublishAsync|AddAndSaveEventAsync|PublishThroughEventBusAsync|SaveEventAndCatalogContextChangesAsync'`
   over `src/` lists no file outside `Catalog.API`, `OrderProcessor`, `Ordering.API`, `PaymentProcessor` and the bus
   libraries (`EventBus`, `EventBusRabbitMQ`, `IntegrationEventLogEF`); the handlers of the last event are the only
   ones left and none of them is in that list.

Traps: the rejected and failed branches are excluded by the stated assumptions; the chain crosses a command bus and
domain events inside `Ordering.API` (and `Ordering.Domain`, `Ordering.Infrastructure`), so no single `publish` call
names the next event; events are declared as separate copies in each service.

MeshMCP guess, from `docs/eda-known-limits.md` L07 only (not from running it): the typed in-house bus is "not read",
so publish and subscribe edges of this flow are expected to be missing and the agent has to fall back to reading.

### M2: renaming an event class

Expected (4 lines):

```
publish Ordering.API
subscribe Catalog.API
subscribe WebApp
subscribe Webhooks.API
```

Evidence (`git grep -n 'OrderStatusChangedToPaidIntegrationEvent\b'` over `src/` at the pinned commit; each service
declares its own copy of the class, the bus routes by `@event.GetType().Name`, `EventBusRabbitMQ/RabbitMQEventBus.cs:33`,
and registers handlers by `typeof(T).Name`, `EventBus/Extensions/EventBusBuilderExtensions.cs:35`):

- publish: `Ordering.API/Application/DomainEventHandlers/OrderStatusChangedToPaidDomainEventHandler.cs:32-39` (constructs and saves it for
  publication); class declared at `Ordering.API/Application/IntegrationEvents/Events/OrderStatusChangedToPaidIntegrationEvent.cs:3`. No other
  `new OrderStatusChangedToPaidIntegrationEvent` exists.
- subscribe: `Catalog.API/Extensions/Extensions.cs:33`, `WebApp/Extensions/Extensions.cs:46`, `Webhooks.API/Extensions/Extensions.cs:23`
  (each also has its own declaration and handler).
- Not in the set: `Ordering.API` does not subscribe to it; `OrderStatusChangedToPaidDomainEvent` and
  `OrderStatusChangedToPaidDomainEventHandler` (decoys: other classes containing the name) are in `Ordering.Domain` and `Ordering.API`;
  no other directory mentions the name.

MeshMCP guess (reading only): class declarations are ordinary symbols, but the subscribe and publish sites go through
the unread typed bus (L07), so a complete answer may need a text search to finish.

### M3, M4: the same questions, naming no event class (backlog 14)

The level 2 pilot (`RESULTS.md`) went straight to `grep` on the class name each prompt gave. M3 is M1 and M4 is M2,
with the same expected answers (asserted by `selftest`), asked by behaviour: M3 starts from "the background order
processor has just decided that the grace period of an order is over" (`OrderProcessor/Services/GracePeriodManagerService.cs:56,60`,
the start of M1), M4 asks about "the integration event that the ordering service publishes once it has recorded an
order as paid" (`Ordering.API/Application/DomainEventHandlers/OrderStatusChangedToPaidDomainEventHandler.cs:32`, the
only one: `PaymentProcessor` publishes the payment result, not the paid status). `selftest` fails if a prompt of M3 or
M4 spells a CamelCase identifier of three or more words (a class name or its stem), other than the answer-format
placeholders (a heuristic: a two-word stem, an `I` prefix or snake_case would pass it). M4 drops M2's last sentence
about look-alike class names, which named no class but pointed at one, and adds "Domain events do not count" (the paid
domain event is raised in `Ordering.Domain`). M3 drops M1's two repository names in brackets; both are excluded by
description, so the expected set is the same. Plain words stay greppable ("grace period", "paid" reach the classes in
one search): a pilot where MeshMCP is still not called is read with that in mind.

Run M3 and M4 in a fresh workspace directory whose parent holds no M1/M2 file: the pilot directory's `results.jsonl`,
`campaign.log` and `tasks.json` name the classes and hold M2's answer, which is M4's.

## Re-deriving blind

`git -C <eShop clone> grep -n -E 'AddSubscription<|PublishAsync|AddAndSaveEventAsync|PublishThroughEventBusAsync' 3c6e531a6063676ece317644f72172fb42a935b3 -- src`
lists every subscription and publication; the rest is following the handlers named above.

## Run

```bash
python3 tasks.py selftest
WS=~/bench-ab14                                        # fresh; M1 M2 by default, --tasks M3 M4 for backlog 14
python3 tasks.py prepare $WS --tasks M3 M4             # refuses an existing $WS/eshop
mkdir -p ~/bench-results/ab14                          # outside the workspace's parent (run.py refuses it there)
python3 ../run.py --tasks $WS/tasks.json --arms C --reps 3 --routing-file $WS/routing.md \
  --exclude-claude-md "$HOME/.claude/**" --results ~/bench-results/ab14/results.jsonl --mesh-binary PATH/mesh-mcp \
  --mesh-config $WS/cfg/eshop.toml --model MODEL --max-budget-usd 1 --reset-worktree \
  --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp
```

That is a dry run (6 runs). A paid run also needs `--execute`, the user's approval and `MESH_AB_APPROVED_RUNS=<N>`.
`routing.md` is made as for `tasks-9.0` (README there). In a workspace task `run.py` runs the agent in the
workspace directory (`ANSWER.txt` and arm C's `CLAUDE.md` live at its root, which is refused if one exists), resets and
checks each child at its commit, and, without a `mesh_config` in the task, indexes every child as a root (`prepare`
writes `cfg/eshop.toml` with the same 20 roots). `--reset-worktree` removes the stray files and directories of the workspace root (a symlink is unlinked, never followed; `CLAUDE.md` is always refused) and
resets the children: use it on the throwaway workspace `prepare` makes.
