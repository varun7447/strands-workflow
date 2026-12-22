# Changelog

## 0.1.0

First public release, on PyPI as a Strands community extension. Earlier versions were used only inside other projects and were never published.

### Fixed

- A worker that was told to stop while it was running a workflow kept going until the run finished. It now stops at once and leaves the run for another worker to pick up after the lease ends.
- When a run waited on several approvals at once, answering the first one woke it early. For a moment the other approvals disappeared from `approvals()`, and approving them failed with "Nothing is waiting for approval". A run now wakes only once every open approval is answered.

### Changed

- Repository layout, packaging, lint, type checks, CI and release follow the Strands extension template. The version comes from the git tag.
- `DurablePlugin` is also exported as `WorkflowPlugin`, the template's name for plugins. Both names work.
- Needs Python 3.11 or later and `strands-agents` 1.70 or later.
