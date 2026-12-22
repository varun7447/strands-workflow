# Changelog

## 0.1.0

First public release, on PyPI as a Strands community extension. Earlier versions were used only inside other projects and were never published.

### Fixed

- A worker that was told to stop while it was running a workflow kept going until the run finished. It now stops at once and leaves the run for another worker to pick up after the lease ends.

### Changed

- Repository layout, packaging, lint, type checks, CI and release follow the Strands extension template. The version comes from the git tag.
- `DurablePlugin` is also exported as `WorkflowPlugin`, the template's name for plugins. Both names work.
- Needs Python 3.11 or later and `strands-agents` 1.70 or later.
