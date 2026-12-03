# Tool-alone check (protocol step 3), published before any paid run

Run 2026-12-03 with the frozen binary `~/bench-big/mesh-mcp-29271d5` on `~/bench-big/ws-eda` (3 roots), from a copy of the warm
cache. Index: cold 8.9 s, warm start 3.0 s, peak RSS 425 MB (`warm.py --again` under `/usr/bin/time -l`).
`tool_check.py` makes the calls an agent on the tool would start with: `analyze_impact` (depth 5, limit 200) and `trace_flow`
(reverse for "who emits", forward for "what follows") on the task's event, queue, route or function, then a second wave on the
names a T agent would try next (hook method, handler function, queue names, event classes; list in the script). 52 calls.
Measure: MENTION RECALL, the share of expected rows whose identifying name appears anywhere in the combined output (generous
upper bound: a mention is not an answer). No task, prompt or expected answer was changed after this run.

| task | expected rows | mentioned | mention recall | output (chars) |
| :-- | --: | --: | --: | --: |
| E1 saleor, entry points of `ORDER_UPDATED` | 37 | 1 | 0.027 | 8,192 |
| E2 saleor, entry points of `ORDER_FULLY_PAID` | 17 | 1 | 0.059 | 5,165 |
| E3 saleor, entry points of `PRODUCT_VARIANT_OUT_OF_STOCK` | 24 | 2 | 0.083 | 6,036 |
| E4 saleor, what `handle_fully_paid_order` sets off | 18 | 1 | 0.056 | 6,849 |
| E5 novu, `POST /v1/events/trigger` to delivery | 23 | 8 | 0.348 | 6,138 |
| E6 vendure, feeders of `update-search-index` | 26 | 0 | 0.0 | 7,835 |

What the tool sees (outputs kept in `~/bench-results/eda/tool-check/E*.md`):
- saleor: no webhook event is a topic for the tool. The plugin manager (`manager.<hook>` dispatched by `getattr` to
  `WebhookPlugin`, then `trigger_webhooks_async`) is not modelled. `ORDER_UPDATED` matches only as a Celery-task-shaped
  heuristic (`send_order_updated`, `delete_expired_orders_task`) and chains end in migrations; `ORDER_FULLY_PAID` and
  `PRODUCT_VARIANT_OUT_OF_STOCK` match nothing.
- novu: the route `POST /v1/events/trigger` is not an entry (controller route not resolved); BullMQ queues named through
  `JobTopicNameEnum` and `super(...)` give partial hits (8 names of 23).
- vendure: `EventBus.publish(new XEvent(...))` / `ofType(XEvent)` and the `update-search-index` job queue are not modelled.

Reading for the run: on these systems the event tools give arm T almost nothing; T can still walk the code with `smart_search`
and `find_dependents` (symbol usages) without a shell, so the pilot measures that. This is a result, not a reason to change
the tool before the run (anti-overfit rule).

## Erratum 2026-12-03: E5 is 0, not 0.348

All 8 E5 mentions above came from the tool repeating the queried name: E5's row names end in the queue name
(`trigger-handler`, `standard`, `ws_socket_queue`, ...), and the check queried those names, so they appear in the tool's own
`## Impact Matrix for` / `## Flow trace for` headings and `No entry matched` lines (outputs kept in
`~/bench-results/eda/tool-check/E5.md`). `tool_check.py` now drops those lines before matching. Re-scored with
`tool_check.py --rescore ~/bench-results/eda/tool-check` (same outputs, no new run): E1 0.027, E2 0.059, E3 0.083, E4 0.056
unchanged, **E5 0.0**, E6 0.0. One remaining mention is borderline: E4 `event order_fully_paid` is found as the handler the
second-wave query `order_fully_paid` named.
