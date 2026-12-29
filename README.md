# strands-workflow

**Agent workflows that finish.** If a worker dies, another one picks up the run after the last saved model or tool call. Runs can wait days for a person's approval without holding a worker. No workflow engine: just SQLite or Postgres.

A community project, not affiliated with or endorsed by the Strands Agents team. Status: preview.

[![PyPI](https://img.shields.io/pypi/v/strands-workflow)](https://pypi.org/project/strands-workflow/)
[![CI](https://github.com/varun7447/strands-workflow/actions/workflows/ci.yml/badge.svg)](https://github.com/varun7447/strands-workflow/actions/workflows/ci.yml)

## Install

```bash
pip install strands-workflow                # SQLite
pip install "strands-workflow[postgres]"    # Postgres too
pip install "strands-workflow[harness]"     # for run.harness()
```

Needs Python 3.11 or later and `strands-agents` 1.70 or later.

## Use

```python
# app.py
import asyncio
from strands import Agent
from strands_workflow import WorkflowRuntime

rt = WorkflowRuntime()     # $STRANDS_WORKFLOW_DB, else sqlite:///runs.db

@rt.workflow
async def pipeline(run, task):
    plan = await run.invoke(Agent(plugins=[run.durable("planner")]), task)
    await run.wait_for("approve")
    code = await run.invoke(Agent(plugins=[run.durable("coder")]), str(plan))
    return str(code)

async def main():
    await rt.start(pipeline, "run-1", "Build the feature")
    await rt.work()          # worker loop; run as many workers as you like

if __name__ == "__main__":
    asyncio.run(main())
```

From anywhere else using the same database:

```python
await rt.status("run-1")
await rt.signal("run-1", "approve", True)
await rt.retry("run-1")      # failed or timed-out runs; saved steps are kept
await rt.list("failed")
await rt.cancel("run-1")
```

`run.durable(...)` returns `DurablePlugin`, a Strands plugin. It is also exported as `WorkflowPlugin`, the template's naming for plugins.

## Examples

Each one runs without an API key, using a scripted model:

| File | Shows |
|---|---|
| [`examples/approval_before_deploy.py`](examples/approval_before_deploy.py) | An agent runs tests by itself; a person approves the deploy |
| [`examples/graph_parallel_branch.py`](examples/graph_parallel_branch.py) | A Graph with tests and a scan in parallel, then ship |
| [`examples/harness_shell_approval.py`](examples/harness_shell_approval.py) | A Strands harness agent whose shell commands need approval |

```bash
python examples/approval_before_deploy.py
```

## Command line

```bash
export STRANDS_WORKFLOW_DB=postgresql://user:password@host/db   # or leave unset for SQLite

strands-workflow worker app.py
strands-workflow start app.py pipeline run-1 --input '"Build the feature"'
strands-workflow runs --status waiting
strands-workflow show run-1
strands-workflow approvals
strands-workflow approve run-1 [id] --comment "Looks good"
strands-workflow reject run-1 [id] --comment "Code freeze"
strands-workflow respond run-1 <id> '"yes"'     # a tool's own question
strands-workflow signal run-1 approve true      # run.wait_for("approve")
strands-workflow retry run-1
strands-workflow cancel run-1
strands-workflow prune --older-than 30d          # delete finished runs
```

Set the database with the variable rather than `--db`, so the password stays out of your process list.

## Wait for a person, with a limit

```python
answer = await run.wait_for("approve", timeout=7 * 24 * 3600, default="reject")
```

The run parks, and the clock keeps running through restarts. It is the database's clock, so workers whose clocks disagree still agree on the deadline. With no signal in time, the answer is `default`, and a later signal can't change it. Signals are kept by name, so one sent before the run reaches `wait_for` is used when it gets there.

## Wait for one of several signals

```python
name, value = await run.wait_any(["approve", "reject", "cancel"], timeout=24 * 3600)
```

The run parks until a signal arrives under any of the names, and returns the first one to arrive. After `timeout` with none, it returns `(None, default)`. A signal under any other name doesn't wake it.

## Retry a step

```python
from strands_workflow import Retry

price = await run.step("quote", fetch_quote, retry=Retry(attempts=5, initial_delay=1, max_delay=30, on=(ConnectionError,)))
```

A failing call is tried again after a growing, jittered delay, and the error reaches the workflow only after the last attempt. List in `on` only the errors worth retrying. Model calls made by agents don't need this: Strands retries throttled and network errors itself (its `retry_strategy`), and only the reply that succeeds is saved.

## Make side effects safe to repeat

```python
from strands_workflow import idempotency_key

@tool
def charge(amount: int) -> str:
    """Charge the customer."""
    return payments.charge(amount, idempotency_key=idempotency_key())
```

Inside `run.step` or a tool of a durable agent, `idempotency_key()` returns a key that stays the same every time that call runs: after a retry, a crash, or a worker losing its lease. Pass it to any service that accepts one, so a call that runs twice takes effect once.

## Approve a tool call

```python
agent = Agent(tools=[deploy, run_tests], plugins=[run.durable("ops", approve={"deploy"})])
result = await run.invoke(agent, "Ship it")     # use run.invoke, not agent.invoke_async
```

The run parks before `deploy` runs, and no worker is held while it waits. Other tools in the same turn still run.

```python
for item in await rt.approvals():               # run_id, id, agent, tool, input, ...
    await rt.approve(item["run_id"], item["id"], by="sam")
    # or: await rt.reject(item["run_id"], item["id"], by="sam", comment="Code freeze")
```

- An approval covers one call with that exact input. After a rejection the agent is told why and carries on.
- To decide by input: `approve=lambda tool, args: tool == "deploy" and args["env"] == "prod"`.
- If several calls wait at once, the run continues when all of them are answered.
- Strands' own interrupts (`tool_context.interrupt(...)` and hooks) also work. They appear in `rt.approvals()` with `kind: "input"`; answer with `rt.respond(run_id, id, value)`. A tool that interrupts starts again from its first line, so interrupt before any side effect.
- `by` is recorded, not verified. Check who may approve in your own app.
- The run's `timeout` counts only time spent working, not time parked. It is one hour unless you pass `rt.start(..., timeout=seconds)`.

## Use a Graph

Build a normal Strands Graph inside the workflow and pass it to `run.invoke`:

```python
@rt.workflow
async def release(run, task):
    b = GraphBuilder()
    b.add_node(Agent(tools=[run_tests]), "test")
    b.add_node(Agent(tools=[scan]), "scan")
    b.add_node(Agent(tools=[deploy], plugins=[run.durable("deployer", approve={"deploy"})]), "deploy")
    b.add_edge("test", "deploy", condition=both_done)
    b.add_edge("scan", "deploy", condition=both_done)
    return str(await run.invoke(b.set_max_node_executions(10).build(), task))
```

Nodes are made durable automatically and named `graph_id/node_id`; add the plugin yourself only to set approvals. Parallel nodes, conditional edges, loops and nested graphs work. Edge conditions must depend only on graph state. Two graphs in one run need different `set_graph_id(...)` values. A graph that fails or hits a limit fails the run, and `rt.retry` continues from the saved steps.

## Use the Strands harness

```python
agent = run.harness("builder", approve={"shell"}, instructions="Fix the failing test.")
result = await run.invoke(agent, task)
```

Same options as `create_harness()`. Sub-agents save their own steps and inherit the approval rules. Sessions and background tasks are off; memory is off unless you pass `memory=True`. Use `approve` rather than the harness's `interventions="smart"`, which asks a model again on every replay.

## Choose a database

| URL | Use it for |
|---|---|
| `sqlite:///runs.db` | One machine, any number of processes. Local disk only, not a network share. |
| `postgresql://user:password@host/db` | Any number of machines. |

Tables are created on first use and upgraded in place when a newer strands-workflow opens them. An older strands-workflow refuses a database that a newer one has upgraded. Switching the URL does not move existing runs. For another database, implement `RunStore`.

## Delete old runs

```python
while await rt.prune(older_than=30 * 24 * 3600):   # 1,000 runs per call
    pass
```

Deletes finished runs (completed, failed, timed out or cancelled) that ended before then, with their steps, signals and approvals. Runs still pending, running or waiting are never deleted. `statuses=["completed"]` narrows it. From the command line: `strands-workflow prune --older-than 30d`.

## Rules for workflow code

- The workflow function runs again from the top after a crash. Put anything with a side effect, and anything that changes between runs (time, random values, API reads), inside an agent tool or `run.step(name, fn)`.
- Build agents and graphs inside the workflow function, without a session manager.
- Keep step and agent names unique within a run and stable across restarts.
- Catching the park doesn't stop it. If code around `wait_for` or `run.invoke` catches the exception (`except Exception:`), the run still parks, and any later step waits until the answer arrives.
- Change `version` when you change a workflow's steps. Keep old workers up until their runs finish.

## Security

- **Stored data is plain text.** Prompts, model replies, tool inputs and tool results are saved unencrypted in the database. Treat it like the data your agents see: restrict who can read it, encrypt the disk or use your database's encryption, and back it up under the same rules.
- **Approvers are not checked.** `by` is recorded as given. Anyone who can write to the database, or call `approve`, `reject`, `respond` or `signal`, can move a run on. Check who may approve in your own app before you call these.
- **Tools can run twice.** If a worker dies after a tool acts but before its result is saved, the tool runs again on the next worker. Pass `idempotency_key()` to payments, deploys and similar services, so a repeat takes effect once.
- **Keep database passwords out of command lines.** Use `STRANDS_WORKFLOW_DB` rather than `--db`.

To report a security problem, use [private vulnerability reporting](https://github.com/varun7447/strands-workflow/security/advisories/new) on GitHub rather than a public issue.

## Not supported yet

Live token streaming, Swarm, graph nodes that are not an Agent or Graph, binary content (images, documents), different versions for different workflows in one runtime, cancelling work already running in a thread.

## Development

```bash
pip install hatch
hatch run prepare     # format, lint, type check, test
```

Or one at a time: `hatch run test`, `hatch run lint`, `hatch run typecheck`, `hatch run format`.

The crash tests run against SQLite by default. To run them against Postgres too:

```bash
STRANDS_WORKFLOW_TEST_DB=postgresql://user:password@host/db hatch run test
```

Releases are published to PyPI by GitHub Actions when a GitHub release is created with a `v` tag, such as `v0.1.0`. The version comes from the tag.

## Resources

- [Strands Agents documentation](https://strandsagents.com/)
- [Strands plugins](https://strandsagents.com/docs/user-guide/sdk/plugins/)
- [Community packages](https://strandsagents.com/docs/community/community-packages/)

## License

Apache 2.0. See [LICENSE](LICENSE).
