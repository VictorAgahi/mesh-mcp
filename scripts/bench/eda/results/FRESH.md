# Unseen repositories: 8.0.1 vs 9.0 (p9/base 7e00ef6), 2026-12-01

24 repositories never used during 9.0 development (`batch` fresh-1: applications; fresh-2: libraries and their examples).
No mesh-mcp or scanner change before measuring. fresh-1 raw results were committed (7e18a79) before any code was read.
No recipes, no configuration. Data: `all-801/`, `all-7e00ef6/` (54 repositories).

## Totals (production truth sites)

| group | repos with truth | sites | 8.0.1 | 9.0 | median recall 8.0.1 / 9.0 | repos at 0 on 9.0 |
| :-- | --: | --: | --: | --: | :-- | --: |
| old dev | 22/25 | 787 | 15 | 442 | 0.0% / 24.2% | 8 |
| old held-out | 5/5 | 229 | 0 | 99 | 0.0% / 39.5% | 2 |
| fresh-1 (apps) | 8/11 | 430 | 82 | 104 | 0.0% / 0.0% | 5 |
| fresh-2 (libs) | 10/13 | 574 | 63 | 288 | 3.8% / 49.5% | 0 |

fresh-1 9.0 gains: 88 of 96 come from one MediatR repository, 8 from one NestJS CQRS repository.

## Regression: Celery consumers and producers (ticket T15, `py_celery.rs`)

`app` imported from a module with neither the token `celery` nor a `tasks` segment is not a Celery app, so
`@app.task` is no consumer and same-file `.delay()` on it is no producer. Documented there as a shortcut.
- saleor (`from ..celeryconf import app`): consumers 73 -> 0 of 86 truth; raw sites 201 -> 76 (88 consumer and 37
  producer sites gone; each of the 37 has a matching `.delay`/`.apply_async` in its function).
- celery/celery `examples/stamping/tasks.py` (`from config import app`): 7 tasks gone.
- Synthetic repro, one file each, task decorators: `from ..celeryconf import app` + `@app.task` (also stacked with a
  second decorator, also with `from celery import Celery` in the file): 8.0.1 reads it, 9.0 does not.
  9.0 gains the bare `@shared_task` from `from celery import shared_task`, which 8.0.1 missed.
- Not regressions among celery/celery losses: signal handlers (`@task_received.connect`), local-variable receivers.
- saleor is held-out; its code was read to diagnose this, so it no longer counts as unseen for Celery.
- nats.go: the 21 distinct names gone are log format strings and header keys 8.0.1 reported as consumers.

### After the fix (T33, `celery-fix/`, 54 repositories)

A module-level app proven in its defining file now decides it. Matched truth sites 933 -> 1013 of 2020; only two
repositories changed: saleor 0 -> 73 of 126 (8.0.1: 74), celery/celery 117 -> 124 of 144. saleor reports no name
8.0.1 did not. The one consumer name of 8.0.1 still missing for a broken reason:
`channel/tasks/saleor3_22.py` writes `from ....celeryconf` one level above the package.
This is a fix made after reading these two repositories: it is not a measure on unseen code.

## Truth scanner errors found (frozen truth NOT changed)

- No NServiceBus `IHandleMessages` pattern (all-our-aggregates: truth 0, 12 mesh sites, all 12 read as real).
- No Azure Service Bus `CreateProcessor`/`CreateSender` (MyRecipeBook: 2 mesh sites, both real).
- No NATS Python (nats.py: truth 0, mesh 188; 10 sampled, publish/subscribe calls); kafkajs: truth 0, mesh 2.
- Practical.CleanArchitecture: all 5 `mediatr` sites are copies of an interface declaration, not consumers.
- EventSourcing.NetCore: 4 of 22 production sites are in test projects.
- vendure: 14 sampled `nestcqrs` sites are its own `EventBus` (no `@nestjs/cqrs`); real events, wrong broker label.
- Celery `.delay` is counted only in files mentioning celery; mesh puts a Python producer on the enclosing
  function line, so truth matching (3 lines slack) undercounts Python producers.
- novu: truth 0 and mesh 0, but it has its own BullMQ/SQS wrappers (6 worker and 6 queue subclasses): both blind.

## mesh-mcp precision, fresh-1 (9.0)

197 production sites: 104 match the truth (not re-read), 90 unmatched ones read or checked as real
(saleor 76 by script, 12 NServiceBus, 2 Azure), 1 false (OtterJet `ApplicationReadyEvent`), 2 wrong names
(vendure: imported constant `QUEUE_NAME` reported as `queue_name`). fresh-2 precision: not judged.

## Not done

Unmatched clusters not judged (except novu's head), so truth recall holes are only partly known. `notes/` skeletons
still say NOT JUDGED. Configuration curve not started. Rust repositories excluded (no Rust truth patterns).
