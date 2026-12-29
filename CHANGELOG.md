# Changelog

## 0.2.0 (unreleased)

### Added

- `run.wait_any(names, timeout=, default=)` parks until a signal arrives under any of the names and returns the first one to arrive, as `(name, value)`.
- `run.step(name, fn, retry=Retry(...))` tries a failing call again with exponential backoff and jitter before the error reaches the workflow.
- `idempotency_key()` gives the step or durable tool call that is running a key that stays the same every time that call runs, including after a crash, so services that accept one can ignore the repeat. `run.idempotency_key(name)` gives the same key from outside the call.
- `rt.prune(older_than=, statuses=, limit=)` and `strands-workflow prune --older-than 30d` delete finished runs with everything saved for them.

### Fixed

- Workflow code that caught the park (`except Exception:` around `wait_for` or `run.invoke`) went on as if nothing was waiting, and the run finished with its fallback. The run now parks anyway, and any later step waits for the answer.
- `wait_for` deadlines used the worker's clock. A worker whose clock ran ahead stretched the wait, and one running behind made the run spin. Deadlines now use the database clock.

### Changed

- A run's `timeout` counts only time spent working. Before, time parked in `wait_for` or for an approval counted too, so a run parked longer than its limit ended `timed_out` when it was answered.
- The database now records its schema version, and a newer strands-workflow upgrades it in place when it opens it. Databases from 0.1.0 are upgraded automatically; their parked runs count parked time only from the upgrade on. An older strands-workflow refuses a database a newer one has upgraded.
- Signals now record when they arrived, which `wait_any` uses to pick the first.
- `RunStore` has new methods: `now()`, `load_signals()` and `prune()`, and `finish_run()` takes `waiting_names`. A custom store without `now()` or `load_signals()` still works, using the worker's clock and the order the names were given.

## 0.1.0

First public release, on PyPI as a Strands community extension. Earlier versions were used only inside other projects and were never published.

### Fixed

- A worker that was told to stop while it was running a workflow kept going until the run finished. It now stops at once and leaves the run for another worker to pick up after the lease ends.
- When a run waited on several approvals at once, answering the first one woke it early. For a moment the other approvals disappeared from `approvals()`, and approving them failed with "Nothing is waiting for approval". A run now wakes only once every open approval is answered.

### Changed

- Repository layout, packaging, lint, type checks, CI and release follow the Strands extension template. The version comes from the git tag.
- `DurablePlugin` is also exported as `WorkflowPlugin`, the template's name for plugins. Both names work.
- Needs Python 3.11 or later and `strands-agents` 1.70 or later.
