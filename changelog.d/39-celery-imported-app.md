### Fixed
- Celery tasks declared on an app imported from a module named neither `celery` nor `tasks`
  (`from ..celeryconf import app`, `from config import app`, `@celeryconf.app.task`) are consumers
  again, and `.delay()` on them in the same file a producer: the file that defines `app = Celery(..)`
  now proves it. On the benchmark: saleor 0 -> 73 of 126 sites, celery/celery 117 -> 124 of 144.
  Index cache schema 39.
