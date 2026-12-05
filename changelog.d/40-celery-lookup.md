### Fixed
- Linking tasks to an imported Celery app is no longer quadratic: the app table is looked up by the paths the
  import can name instead of walked per task (4,000-file worst case 10.3 s -> 0.6 s). `from . import app` now
  names only the package's `__init__.py`.
