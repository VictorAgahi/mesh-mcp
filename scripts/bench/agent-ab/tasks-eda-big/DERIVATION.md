# tasks-eda-big: truth derivation (first pass) and every judgment call

Tools: Python `ast` and grep only (`truth/`), run on the pinned trees in `~/bench-big/src-eda/` (identical to the workspace
except the removed agent files). mesh-mcp never used. Reproduce the saleor rows:
`SALEOR_SRC=~/bench-big/src-eda/saleor python3 truth/derive_saleor.py --write expected --hops` (the novu and vendure rows are
curated by hand from the listed evidence; `truth/vendure_events.py <vendure_root>` regenerates the publisher list).

## What the first pass found wrong in the scout truth
1. Scout Q5 (E1) missed `graphql OrderUpdate` (`order_update.py:185`, a direct `call_order_event(..., ORDER_UPDATED, ...)` in
   `_post_save_action`) and the task `saleor.order.tasks.send_order_updated` (`order/tasks.py:55`, only enqueued from two
   migrations but itself a task that emits). Cause: the scout seeded the reverse search with function names instead of the event
   constant, so direct references in a mutation's own method were never reported. Seeds are now the constant itself.
2. The `WEBHOOK_EVENTS_FOR_*` sets only pre-fetch the webhooks to call (`get_webhooks_for_multiple_events(SET)`); the emission is
   the explicit `WebhookEventAsyncType.X` in the `call_order_event(s)` argument. Counting set references as emissions (the scout
   comment says it did) would add every order-creating path to ORDER_UPDATED. They are not seeds.
3. `Meta.webhook_events_info` is documentation (181 sites). `entries.py` skips any reference inside a `Meta` class. This is also
   the shortcut a grep agent can take: it finds 3 of E1's 37 rows, 2 of E2's 17, 3 of E3's 24.

## Scope rules (in the prompts)
- saleor: tests, migrations and management commands (`populatedb`) are out. Entry points: GraphQL mutation classes (queries,
  subscriptions, `WebhookQueries`, `OrderQueries`, `Subscription` are class-body references and dropped), Celery tasks (decorated
  with `app.task`, whoever enqueues them, so `send_order_updated` counts), HTTP views.
- Dispatch by name counts like a call (`getattr(manager, ORDER_WEBHOOK_EVENT_MAP[event])`, plugin-manager hooks run in the plugins
  that define them, `.delay`). A request to an external app followed by the handling of the app's response counts as continuing:
  this keeps `TransactionRequestAction`, `TransactionRequestRefundForGrantedRefund`, `transaction_release_funds_for_checkout_task`
  and the task `handle_transaction_request_task` (the scout marked these "debatable"; the prompt now decides).
- Ignored rows (both directions), all with the reason:
  - E1-E3: the three plugin-webhook views `handle_plugin_webhook`, `handle_plugin_per_channel_webhook` and `handle_global_plugin_webhook` (all in
    `saleor.plugins.views`): reachable only through the plugin manager's dispatch on the plugin id in the URL (`manager.webhook`, then
    `__run_method_on_single_plugin(plugin, "webhook")`, then `StripeGatewayPlugin.webhook`); a `CONFIGURATION_PER_CHANNEL` guard in the global one is a condition, which the prompt counts.
  - E4: `EVENT NOTIFY_USER` (the deprecated event `WebhookPlugin.notify` emits for every `manager.notify`; follows from the NOTIFY rows).
  - E5: `producer ProcessUnsnoozeJob ws_socket_queue` (RunJob reaches it only for an unsnooze job, created by a different route, not by
    the trigger) and `worker SocketWorkerService` (the feature-flagged HTTP alternative to the BullMQ socket worker, same topic).
  - E6: none. `AssetService.create`, `AssetService.createSystemAsset` and `UploadAssetTool.execute` publish `AssetEvent` with type `created`, which the
    search handler ignores; the prompt says every publication counts whatever the type value, so they are scored rows (second-pass agreement).
- novu E5: `JobTopicNameEnum` values are the topics; a producer is the class whose own file holds the `add`/`addBulk` call (so
  `TriggerBase`, not `TriggerMulticast`); `step` rows are the 11 classes `SendMessage` hands each step type to (the `TRIGGER` type
  does nothing). Not the bulk endpoint (`ProcessBulkTrigger` adds to the same queue but is another route). Out: `ACTIVE_JOBS_METRIC`
  and `INBOUND_PARSE_MAIL` queues (not on the path), `worker-topics.ts` (a config of which topics a deployment may produce).
- vendure E6: the eight event classes with a handler in `DefaultSearchPlugin.onApplicationBootstrap` (AssetEvent, CollectionModificationEvent,
  ProductChannelEvent, ProductEvent, ProductVariantChannelEvent, ProductVariantEvent, StockMovementEvent, TaxRateModificationEvent), and
  every `eventBus.publish(new X)` of those classes. `ProductEvent` and `ProductVariantEvent` also reach `CollectionService.triggerApplyFiltersJob`,
  whose job publishes `CollectionModificationEvent` from `CollectionService.onModuleInit` (the queue's processor is a closure inside that
  method, so that is the method named). `AssetEvent` publishers count whatever the type value. `TaxRateModificationEvent` only reindexes when the tax zone is the channel default (a branch, counted).
  Direct enqueuers (`SearchIndexService.*`, the `reindex` callers) are excluded by the prompt: they add jobs, they do not publish events.

## Per task
| id | question | scored rows | ignored | hops (farthest scored row) | main ambiguities |
|---|---|---|---|---|---|
| E1 | entry points that can run `WebhookPlugin.order_updated` | 37 (31 mutations, 6 tasks) | 3 views | 8 reference edges (scout: up to 12 with the sync-webhook re-entry) | alias enum `WebhookEventType.ORDER_UPDATED` in `OrderUpdateShipping`; note/line mutations emit ORDER_UPDATED or DRAFT_ORDER_UPDATED by status (counted); transaction re-entry paths |
| E2 | entry points that trigger `ORDER_FULLY_PAID` | 17 (13 mutations, 4 tasks) | 3 views | 10 | same re-entry rule; `OrderMarkAsPaid` reaches it through two functions |
| E3 | entry points that trigger `PRODUCT_VARIANT_OUT_OF_STOCK` | 24 (20 mutations, 4 tasks) | 3 views | 15 | direct trigger, no plugin manager; `call_event(trigger_...)` passes the function as a value; sibling members `..._IN_CHANNEL`, `..._FOR_CLICK_AND_COLLECT` are a trap; allocation flags (`allocate_stock=False` default) are branches |
| E4 | what `handle_fully_paid_order` sets off (EVENT/NOTIFY/TASK) | 18 (12 events, 3 notifications, 3 email tasks) | `EVENT NOTIFY_USER` | 9 call hops (gift-card branch: fulfil, stock, events) | gift cards only if `automatically_fulfill_non_shippable_gift_card`; generic delivery tasks excluded by the prompt |
| E5 | novu `POST /v1/events/trigger`: queues, workers, producers, steps | 23 (4 queues, 4 workers, 4 producers, 11 steps) | 2 | 20 (route to socket emit; scout) | socket worker vs Cloudflare path, SQS vs BullMQ, `TriggerBase` vs subclasses |
| E6 | vendure: publishers of events that feed `update-search-index` | 26 | 0 | 8 (ProductService.update to IndexerController via collection filters) | `event.type` branches; tax-zone condition; closure inside `onModuleInit` |

Hops for E1-E3 are measured by `derive_saleor.py --hops` (reference edges from the entry's class to the seed constant or function: E1 min 1,
median 2, max 8; E2 2/6/10; E3 1/7/15; the counts include the 2-3 dropped class entries). E4 is the forward chain length in `forward.py --why`. E5 and E6
are the scouts' counts, re-read here. No task reaches 200 rows: all qualify by the >= 3 hops arm of the scale rule; the workspace is
1.47 M to 2.91 M lines depending on the cut (`tasks.py loc`).

## Known risks of the first pass (the second pass is there for these)
- Name-based reverse search over-approximates on name collisions (hand-checked: `create_order_line` -> `increase_allocations` for DraftOrderCreate,
  `order_refunded` for PaymentRefund, `allocate_stocks` callers) and under-approximates calls it cannot see (a hook looked up through a variable
  that is not a literal constant; subclasses that inherit an emitting method: the only subclass of an entry class is `TransactionUpdate`, already in).
- E4 is a name-based forward closure (243 functions visited); only the three email tasks are checked against `get_user_event_map`.
- E5 was checked against the 20 queue `add` sites by grep, and the reachability of each producer was read, not computed.

## Review round 1 changes (after the second pass)
1. E4 gains `EVENT PRODUCT_VARIANT_BACK_IN_STOCK_IN_CHANNEL` and `..._FOR_CLICK_AND_COLLECT`: `decrease_stock > decrease_allocations > deallocate_stock`
   puts `trigger_back_in_stock_in_channel_events_for_stocks` on commit (`management.py:443`), which loops over a list of `(stocks, trigger, options)` tuples and
   calls `trigger(...)` (`channel_stock_availability.py:129-155`; emits `channel_stock_events.py:99` and `:129`). `forward.py` now follows a function name stored in
   a tuple or list literal as if called. The same change made the closure reach `generate_deferred_payloads`: dropped by the prompt's own rule (email tasks only;
   `derive_saleor.py` keeps TASK rows defined in the `user_email` and `admin_email` task modules). The out-of-stock channel events are triggered from
   `allocate_stocks`, not from `decrease_stock`, so they stay out.
2. The third plugin-webhook view `handle_global_plugin_webhook` joins the ignored views of E1-E3 (reason above).
3. `graphql OrderBulkCreate` removed from E1 and E3: a name collision. `create_single_order` calls its own classmethod `cls.create_fulfillments`
   (`order_bulk_create.py:2061`, `:2120`), not `order.actions.create_fulfillments`; the mutation emits only `order_bulk_created`. `derive_saleor.py --collisions` lists every
   entry that exists only through a `cls.x()`/`self.x()` own-method name match: OrderBulkCreate (pruned, `COLLISION_FALSE_POSITIVES`) and
   `task saleor.payment.tasks.transaction_release_funds_for_checkout_task` (kept: `request_cancelation_action` > `manager.transaction_cancelation_requested` >
   `WebhookPlugin.transaction_cancelation_requested` > its own `self._request_transaction_action` > `trigger_transaction_request` > `handle_transaction_request_task`, a real
   own-method link). No other entry of E1-E3 depends on that kind of match.
4. E6: the three Asset rows are scored rows (see above).
5. Workspace layout: `tasks.json` and the mesh config moved to `WS/meta/`; the agent's cwd is `WS/run/eda` and is alone in its parent (`success_cmd` pointed at
   `tasks.py` next to `expected/`, one directory above the cwd). The commit hashes are unchanged.

## Reconciliation with the second pass
Second pass: `~/bench-truth-eda/second-pass-eda/out/E*.txt` and `METHOD.md` (an MRO-aware static call graph over saleor; hand reading for novu and vendure), derived from the
prompts alone. `tasks.py check` of each file against the corrected `expected/` (ignored rows dropped from the answer):

| task | second-pass rows | scored rows | F1 | rows in the second pass but ignored | scored rows missing from it | ignored rows it did not list |
|---|---|---|---|---|---|---|
| E1 | 40 | 37 | 1.0 | 3 plugin-webhook views | 0 | 0 |
| E2 | 20 | 17 | 1.0 | 3 plugin-webhook views | 0 | 0 |
| E3 | 27 | 24 | 1.0 | 3 plugin-webhook views | 0 | 0 |
| E4 | 19 | 18 | 1.0 | `EVENT NOTIFY_USER` | 0 | 0 |
| E5 | 24 | 23 | 1.0 | `producer ProcessUnsnoozeJob ws_socket_queue` | 0 | `worker SocketWorkerService` |
| E6 | 26 | 26 | 1.0 | none | 0 | none |

Before the corrections the differences were: OrderBulkCreate (first pass false positive, E1 and E3), the two channel back-in-stock events (first pass false negative, E4),
the third view, and the three Asset rows (a scoring choice). The remaining differences are exactly the ignored rows. Both passes are static analyses of the same
sources; agreement shows they do not share the first pass's name collisions, not that either is complete.
