"""Durable runs for Strands agents: claim, journal, replay, wait, recover."""

from __future__ import annotations

import asyncio
import builtins
import contextvars
import copy
import hashlib
import json
import logging
import os
import time
import uuid
from typing import Any, Awaitable, Callable, Collection, NoReturn, cast

from strands import Agent
from strands.interrupt import InterruptException
from strands.middleware import ExecuteToolStage, InvokeModelStage, ModelStopReason, ToolResultEvent
from strands.multiagent.base import Status
from strands.multiagent.graph import Graph
from strands.plugins import Plugin
from strands.types._events import ToolInterruptEvent

from .stores import RunStore, open_store

logger = logging.getLogger(__name__)


Approve = Collection[str] | Callable[[str, dict], bool]


class Suspended(Exception):
    """The run is parked until signal() or an approval arrives. Let this propagate."""

    def __init__(self, waiting_for: str, interrupts: Collection[dict] = (), wake_at: float | None = None):
        super().__init__(waiting_for)
        self.wake_at = wake_at
        self.waiting_for, self.interrupts = waiting_for, list(interrupts)


class _Call:
    """A tool call in progress. Agents that run inside it save their steps under its key."""

    def __init__(self, run: Run, key: str):
        self.run, self.key, self.children = run, key, 0
        self.turns: set[str] = set()


_current_call: contextvars.ContextVar[_Call | None] = contextvars.ContextVar("strands_workflow_call", default=None)
_TURN = "_workflow_turn"


class _ToolInterrupted(Exception):
    def __init__(self, event: ToolInterruptEvent):
        self.event = event


def _claim_object(obj: Any, run: "Run") -> None:
    """Agents and graphs keep history in memory, so one left over from another run would corrupt replay."""
    if getattr(obj, "_workflow_run", run) is not run:
        raise ValueError("Build agents and graphs inside the workflow function, not at module level")
    if getattr(obj, "_session_manager", None) or getattr(obj, "session_manager", None):
        raise ValueError("Remove the session manager: the durable run already saves this history")
    obj._workflow_run = run


def _diff(before: dict, after: dict) -> dict:
    return {
        "set": {k: v for k, v in after.items() if k not in before or before[k] != v},
        "deleted": [k for k in before if k not in after],
    }


class Run:
    """One claimed run. Passed to your workflow function."""

    def __init__(self, store: RunStore, record: dict, owner: str, lease: float, claimed_at: float):
        self.id: str = record["id"]
        self.input = record["input"]
        self._store, self._owner, self._lease = store, owner, lease
        self._expires = claimed_at + lease
        self._task = asyncio.current_task()
        self._agents: set[str] = set()
        self._fatal: Exception | None = None
        self._interrupts: dict[str, dict] = {}  # Strands interrupt id -> what we show the approver
        self._seen: dict[str, int] = {}
        self._approvals: dict[str, dict] = {}  # by interrupt name, which survives the trip up from a sub-agent
        self._parked: Suspended | None = None

    async def step(self, name: str, fn: Callable[[], Awaitable[Any]]) -> Any:
        """Return the saved result, or run fn once and save it. Results must be JSON-serializable."""
        found, saved = await self.load(name)
        if found:
            return saved
        if time.monotonic() >= self._expires:
            self._abandon()
        result = await fn()
        json.dumps(result)  # a result that can't be saved is the workflow's error, not the store's
        try:
            saved = await self._store.save_step(self.id, self._owner, name, result)
        except Exception:
            logger.exception("run_id=<%s>, step=<%s> | could not save the step", self.id, name)
            saved = False
        if not saved:
            self._abandon()
        return result

    async def load(self, name: str) -> tuple[bool, Any]:
        self._still_parked()
        try:
            return await self._store.load_step(self.id, name)
        except Exception:
            logger.exception("run_id=<%s>, step=<%s> | could not read the step", self.id, name)
            self._abandon()

    async def wait_for(self, name: str, *, timeout: float | None = None, default: Any = None) -> Any:
        """Park the run until signal(run_id, name, value). No worker is held while waiting.

        After timeout seconds without a signal, returns default. The clock keeps running through restarts,
        and the outcome is saved, so a late signal can't change it. The clock is the database's, so workers with
        different clocks agree. Time parked here does not count toward the run's own timeout.
        """
        key, wake_at = f"wait:{name}", None
        found, saved = await self.load(key)
        if found:
            return saved["value"]
        found, value = await self._store.load_signal(self.id, name)
        if not found and timeout is not None:

            async def until():
                return await self._now() + timeout

            wake_at = await self.step(f"{key}:until", until)
            if await self._now() >= wake_at:
                found, value = True, default
        if not found:
            raise self._park(Suspended(name, wake_at=wake_at))

        async def outcome():
            return {"value": value}

        return (await self.step(key, outcome))["value"]

    def durable(self, agent_name: str, *, approve: Approve = ()) -> "DurablePlugin":
        """Plugin for one agent. The name must be unique within the run and stable across restarts.

        approve: tools that need a person's approval before they run. Either tool names, or a function
        (tool_name, tool_input) -> bool that always gives the same answer for the same input.
        """
        if isinstance(approve, str):
            raise TypeError("approve takes a collection of tool names, such as {'deploy'}")
        if agent_name in self._agents:
            raise ValueError(f"agent name {agent_name!r} is already used in this run")
        self._agents.add(agent_name)
        return DurablePlugin(self, agent_name, approve)

    def harness(self, agent_name: str, *, approve: Approve = (), **options: Any) -> Agent:
        """A Strands harness agent (pip install strands-harness) set up for this run.

        Takes the same options as create_harness(). Sessions and background tasks are off because the run
        replaces the first and can't replay the second. Memory is off unless you ask for it.
        """
        from strands_harness import create_harness

        for option in ("session", "background_tasks"):
            if options.pop(option, False):
                raise ValueError(f"{option} can't be used inside a workflow run")
        options.setdefault("memory", False)
        plugins = [self.durable(agent_name, approve=approve), *(options.pop("plugins", None) or [])]
        return create_harness(session=False, background_tasks=False, plugins=plugins, **options)

    async def invoke(self, target: Agent | Graph, prompt: Any, **kwargs: Any) -> Any:
        """Run an agent or a Graph. If it asks for approval or input, park the run until that arrives."""
        self._still_parked()
        self._attach(target)
        result = await target.invoke_async(prompt, **kwargs)
        while self._is_interrupted(result):
            responses, missing = [], []
            for interrupt in result.interrupts:  # type: ignore[union-attr]
                item = self._describe(interrupt)
                found, value = await self._store.load_signal(self.id, item["id"])
                if found:
                    responses.append({"interruptResponse": {"interruptId": interrupt.id, "response": value}})
                else:
                    missing.append(item)
            if missing:
                raise self._park(Suspended(missing[0]["id"], missing))
            result = await target.invoke_async(responses, **kwargs)  # type: ignore[arg-type]
        if getattr(result, "status", None) == Status.FAILED:
            nodes = sorted(n.node_id for n in target.state.failed_nodes)  # type: ignore[union-attr]
            raise RuntimeError(f"graph failed (nodes: {nodes or 'none, an execution limit was reached'})")
        return result

    @staticmethod
    def _is_interrupted(result: Any) -> bool:
        return getattr(result, "stop_reason", None) == "interrupt" or (
            getattr(result, "status", None) == Status.INTERRUPTED
        )

    def _describe(self, interrupt: Any) -> dict:
        if interrupt.id in self._interrupts:
            return self._interrupts[interrupt.id]
        # Raised by a hook, outside our middleware. Some providers reuse tool ids between turns, so count them.
        self._seen[interrupt.id] = n = self._seen.get(interrupt.id, 0) + 1
        return {"id": f"{interrupt.id}#{n}", "kind": "input", "name": interrupt.name, "reason": interrupt.reason}

    def _attach(self, target: Any, path: str = "") -> None:
        """Make every agent in a graph durable, naming each by its place in the graph."""
        if isinstance(target, Graph):
            _claim_object(target, self)
            for node_id, node in target.nodes.items():
                self._attach(node.executor, f"{path or target.id}/{node_id}")
        elif not isinstance(target, Agent):
            raise NotImplementedError(
                f"{type(target).__name__} {path!r} is not supported: use Agent or Graph, or call it in run.step()"
            )
        elif getattr(target, "_workflow_run", None) is not self:
            if not path:
                raise ValueError("Create the agent with plugins=[run.durable('some-name')]")
            self.durable(path).init_agent(target)

    def _park(self, suspended: Suspended) -> Suspended:
        self._parked = suspended
        return suspended

    def _still_parked(self) -> None:
        """Once the run has parked, it may not do more work, even if workflow code caught the park."""
        if self._parked is not None:
            logger.warning("run_id=<%s> | workflow code caught the park, parking anyway", self.id)
            raise self._parked

    async def _now(self) -> float:
        """The database clock when the store has one, so a worker's own clock can't move a deadline."""
        now = getattr(self._store, "now", None)
        return await now() if now else time.time()

    def _abandon(self) -> NoReturn:
        """Stop here. The lease runs out and a worker resumes from the last saved step."""
        self._task.cancel()  # type: ignore[union-attr]
        raise asyncio.CancelledError("run abandoned")

    def _fail(self, error: Exception) -> NoReturn:
        """Fail the run from inside a tool call, where Strands would show the model an ordinary tool error."""
        self._fatal = error
        self._task.cancel()  # type: ignore[union-attr]
        raise asyncio.CancelledError("run failed") from error

    async def _heartbeat(self):
        while True:
            await asyncio.sleep(self._lease / 3)
            asked_at = time.monotonic()
            try:
                renewed = await self._store.renew_lease(self.id, self._owner, self._lease)
            except Exception:
                logger.warning("run_id=<%s> | lease renewal failed, retrying", self.id, exc_info=True)
                if time.monotonic() < self._expires:
                    continue
                renewed = False
            if not renewed:
                self._task.cancel()  # type: ignore[union-attr]
                return
            self._expires = asked_at + self._lease


class DurablePlugin(Plugin):
    """Saves every model reply and tool result, and returns the saved ones on replay."""

    name = "durable"

    def __init__(self, run: Run, agent_name: str, approve: Approve = ()):
        super().__init__()
        self.run, self.agent_name, self.turn = run, agent_name, 0
        self._needs_approval = approve if callable(approve) else lambda name, _: name in approve
        self._approve = approve
        self._used = False

    def init_agent(self, agent):
        if self._used:
            # Sub-agents are built during a tool call and inherit their parent's plugins, approvals included.
            call = _current_call.get()
            if call is None or call.run is not self.run:
                raise ValueError("Use a separate run.durable(name) for each agent")
            call.children += 1
            DurablePlugin(self.run, f"{self.agent_name}-sub{call.children}", self._approve).init_agent(agent)
            return
        self._used = True
        _claim_object(agent, self.run)
        agent.add_middleware(InvokeModelStage, self._model)
        agent.add_middleware(ExecuteToolStage, self._tool)

    def _position(self, agent) -> tuple[str, int, _Call | None]:
        """Where this agent is: its key prefix and how many model replies it has had.

        Inside a tool call the count lives in the agent's state, because Strands resets or restores that
        state when it restarts or resumes the agent. The prefix keeps separate calls apart.
        """
        call = _current_call.get()
        if call is None or call.run is not self.run:
            return self.agent_name, self.turn, None
        return f"{call.key}/{self.agent_name}", agent.state.get(_TURN) or 0, call

    async def _model(self, ctx, next_fn):
        async def call():
            async for event in next_fn(ctx):
                if isinstance(event, ModelStopReason):
                    final = event
            reason, message, *rest = final["stop"]
            seen: set[str] = set()
            for block in message["content"]:  # some providers give parallel calls the same id
                if tool_use := block.get("toolUse"):
                    base, n = tool_use["toolUseId"], 1
                    while tool_use["toolUseId"] in seen:
                        n += 1
                        tool_use["toolUseId"] = f"{base}-{n}"
                    seen.add(tool_use["toolUseId"])
            return [reason, message, *rest]

        agent = ctx.agent
        if getattr(agent, "_background_tasks", None) is not None:
            raise ValueError("Background tasks can't be replayed: create the agent with background_tasks=False")
        prefix, turn, inside = self._position(agent)
        key = f"{prefix}/{turn + 1:04d}-model"
        if inside and key in inside.turns:
            raise RuntimeError(
                f"agent {self.agent_name!r} was reset and reused within one tool call, which can't be replayed"
            )
        stop = await self.run.step(key, call)
        # Advance only after success, so failed attempts don't shift replay.
        if inside:
            inside.turns.add(key)
            agent.state.set(_TURN, turn + 1)
        else:
            self.turn = turn + 1
        yield ModelStopReason(*stop)

    async def _tool(self, ctx, next_fn):
        if getattr(ctx.tool, "tool_type", "") == "structured_output":
            async for event in next_fn(ctx):  # only validates the saved reply, and must run to set the output
                yield event
            return

        agent, tool_use = ctx.agent, ctx.tool_use
        request_state = ctx.invocation_state.setdefault("request_state", {})

        async def call():
            state_before, request_before = copy.deepcopy(agent.state.get()), copy.deepcopy(request_state)
            stopping, final = getattr(agent, "_deferred_cancel", False), None
            token = _current_call.set(_Call(self.run, key))
            try:
                async for event in next_fn(ctx):
                    if isinstance(event, ToolInterruptEvent):
                        raise _ToolInterrupted(event)
                    if isinstance(event, ToolResultEvent):
                        final = event
            finally:
                _current_call.reset(token)
            stop = getattr(agent, "_deferred_cancel", False) and not stopping
            return {
                "result": final.tool_result,
                "state": _diff(state_before, agent.state.get()),
                "request_state": _diff(request_before, request_state),
                "stop": {"message": getattr(agent, "_cancel_message", None)} if stop else None,
            }

        # The tool id comes from the saved model reply, so parallel tools replay safely.
        prefix, turn, _ = self._position(agent)
        key = f"{prefix}/{turn:04d}-tool-{tool_use['toolUseId']}"
        try:
            found, saved = await self.run.load(key)
            if not found:
                denied = self._check_approval(ctx, key)
                saved = await self.run.step(key, call if denied is None else lambda: self._denial(tool_use, denied))
        except _ToolInterrupted as e:
            for interrupt in e.event.interrupts:
                self._note(interrupt, key, "input", tool_use)
            yield e.event
            return
        except InterruptException as e:
            self._interrupt_kind(e.interrupt, key, tool_use)
            raise
        except Exception as e:
            self.run._fail(e)

        for name, value in saved["state"]["set"].items():
            agent.state.set(name, value)
        for name in saved["state"]["deleted"]:
            agent.state.delete(name)
        request_state.update(saved["request_state"]["set"])
        for name in saved["request_state"]["deleted"]:
            request_state.pop(name, None)
        if saved["stop"]:
            agent.cancel(message=saved["stop"]["message"], after_current_tools=True)
        yield ToolResultEvent(saved["result"])

    def _check_approval(self, ctx, key) -> dict | None:
        """None if the tool may run, else the rejection. Raises InterruptException until someone answers."""
        name, tool_input = ctx.tool_use["name"], ctx.tool_use["input"]
        if not self._needs_approval(name, tool_input):
            return None
        # The input is part of the id, so an approval can't carry over to a call with different input.
        digest = hashlib.sha256(json.dumps(tool_input, sort_keys=True, default=str).encode()).hexdigest()[:12]
        answer = ctx.interrupt(f"approve:{key}:{digest}").response
        approved = isinstance(answer, dict) and answer.get("approved") is True
        return None if approved else (answer if isinstance(answer, dict) else {})

    @staticmethod
    async def _denial(tool_use, answer):
        comment = f" Reason: {answer['comment']}" if answer.get("comment") else ""
        text = f"A person rejected this call, so it did not run.{comment}"
        return {
            "result": {"toolUseId": tool_use["toolUseId"], "status": "error", "content": [{"text": text}]},
            "state": _diff({}, {}),
            "request_state": _diff({}, {}),
            "stop": None,
        }

    def _interrupt_kind(self, interrupt, key, tool_use):
        if interrupt.name.startswith(f"approve:{key}:"):
            self._note(interrupt, key, "approval", tool_use, interrupt.name)
        else:
            self._note(interrupt, key, "input", tool_use)

    def _note(self, interrupt, key, kind, tool_use, public_id=None):
        if interrupt.name in self.run._approvals:  # passed up from a sub-agent: show its tool, not ours
            self.run._interrupts[interrupt.id] = self.run._approvals[interrupt.name]
            return
        item = {
            "id": public_id or f"{key}:{interrupt.id}",
            "kind": kind,
            "agent": self.agent_name,
            "tool": tool_use["name"],
            "input": tool_use["input"],
            "name": interrupt.name,
            "reason": interrupt.reason,
        }
        self.run._interrupts[interrupt.id] = item
        if kind == "approval":
            self.run._approvals[interrupt.name] = item


def default_url() -> str:
    return os.environ.get("STRANDS_WORKFLOW_DB") or "sqlite:///runs.db"


class WorkflowRuntime:
    """Pass a database URL or your own RunStore. The default is $STRANDS_WORKFLOW_DB, else sqlite:///runs.db.

    version: runs only resume on workers with the same version. Change it when you change a
    workflow's steps, and keep old workers up until their runs finish.
    max_crashes: give up on a run that keeps killing its worker.
    """

    def __init__(
        self, store: str | RunStore | None = None, *, version: str = "1", lease: float = 30, max_crashes: int = 5
    ):
        store = store or default_url()
        self.store = open_store(store) if isinstance(store, str) else store
        self.version, self.lease, self.max_crashes = version, lease, max_crashes
        self.workflows: dict[str, Callable[[Run, Any], Awaitable[Any]]] = {}

    def workflow(self, fn):
        self.workflows[fn.__name__] = fn
        return fn

    async def start(self, workflow, run_id: str, input: Any = None, *, timeout: float = 3600) -> bool:
        """Queue a run. Returns False if run_id already exists, so duplicate triggers are harmless.

        timeout: seconds the run may spend working. Time parked in wait_for or for an approval does not count.
        """
        name = workflow if isinstance(workflow, str) else workflow.__name__
        if name not in self.workflows:
            raise ValueError(f"unknown workflow {name!r}")
        return await self.store.create_run(run_id, name, self.version, input, timeout)

    async def status(self, run_id: str) -> dict | None:
        return await self.store.get_run(run_id)

    async def list(self, status: str | None = None, limit: int = 100) -> builtins.list[dict]:
        return await self.store.list_runs(status, limit)

    async def signal(self, run_id: str, name: str, value: Any) -> bool:
        """Deliver a value to wait_for(name). The first one wins."""
        return await self.store.signal(run_id, name, value)

    async def approvals(self, run_id: str | None = None) -> builtins.list[dict]:
        """Everything waiting on a person, with the tool and its exact input."""
        return await self.store.pending_interrupts(run_id)

    async def approve(self, run_id: str, id: str, *, by: str | None = None, comment: str | None = None) -> bool:
        return await self.respond(run_id, id, {"approved": True, "by": by, "comment": comment}, kind="approval")

    async def reject(self, run_id: str, id: str, *, by: str | None = None, comment: str | None = None) -> bool:
        """The tool does not run; the agent is told why and carries on."""
        return await self.respond(run_id, id, {"approved": False, "by": by, "comment": comment}, kind="approval")

    async def respond(self, run_id: str, id: str, response: Any, *, kind: str = "input") -> bool:
        """Answer a tool's own interrupt. Returns False if it isn't pending. The first answer wins."""
        if response is None:
            raise ValueError("response must not be None")
        if not any(i["id"] == id and i["kind"] == kind for i in await self.approvals(run_id)):
            return False
        return await self.store.signal(run_id, id, response)

    async def cancel(self, run_id: str) -> bool:
        """Stop a run. A worker that is busy with it notices within a third of its lease."""
        return await self.store.cancel_run(run_id)

    async def retry(self, run_id: str, *, timeout: float = 3600) -> bool:
        """Requeue a failed, timed-out or cancelled run. Saved steps are kept."""
        return await self.store.retry_run(run_id, timeout)

    async def run_next(self) -> str | None:
        """Claim and execute one run. Returns its id, or None if nothing was claimable."""
        owner, claimed_at = uuid.uuid4().hex, time.monotonic()
        record = await self.store.claim_next_run(owner, self.version, list(self.workflows), self.lease)
        if record is None:
            return None
        task = asyncio.create_task(self._execute(record, owner, claimed_at))
        try:
            await task
        except asyncio.CancelledError:
            # Not task.done(): cancelling us also cancels the task we await, so it is always done by now.
            if asyncio.current_task().cancelling():  # type: ignore[union-attr]  # we were cancelled, not the run
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                raise
        return cast(str, record["id"])

    async def work(self, *, concurrency: int = 4, poll: float = 1.0) -> None:
        """Worker loop. Runs until cancelled."""

        async def loop():
            while True:
                try:
                    if await self.run_next() is None:
                        await asyncio.sleep(poll)
                except Exception:
                    logger.exception("worker error, retrying")
                    await asyncio.sleep(poll)

        await asyncio.gather(*(loop() for _ in range(concurrency)))

    @staticmethod
    def _waiting(suspended: Suspended) -> dict[str, Any]:
        items = json.loads(json.dumps(suspended.interrupts, default=str))
        return {
            "status": "waiting",
            "waiting_for": suspended.waiting_for,
            "interrupts": items,
            "wake_at": suspended.wake_at,
        }

    async def _execute(self, record: dict, owner: str, claimed_at: float) -> None:
        run = Run(self.store, record, owner, self.lease, claimed_at)
        beat = asyncio.create_task(run._heartbeat())
        end: dict[str, Any]
        try:
            if record["attempts"] > self.max_crashes:
                end = {"status": "failed", "error": f"worker stopped {record['attempts']} times during this run"}
            else:
                try:
                    async with asyncio.timeout(record["seconds_left"]) as limit:
                        result = await self.workflows[record["workflow"]](run, record["input"])
                        run._still_parked()
                    json.dumps(result)  # an unsaveable result fails the run here instead of looping
                    end = {"status": "completed", "result": result}
                except Suspended as e:
                    end = self._waiting(e)
                except asyncio.CancelledError:
                    if run._fatal is None:
                        raise
                    asyncio.current_task().uncancel()  # type: ignore[union-attr]
                    end = {"status": "failed", "error": repr(run._fatal)}
                except Exception as e:
                    if run._parked is not None:
                        logger.warning("run_id=<%s> | workflow code turned the park into %r, parking anyway", run.id, e)
                        end = self._waiting(run._parked)
                    elif limit.expired():
                        end = {"status": "timed_out"}
                    else:
                        end = {"status": "failed", "error": repr(e)}
            # If the lease was lost this changes nothing. If cancelled, the lease expires and a worker resumes it.
            await self.store.finish_run(run.id, owner, **end)
        finally:
            beat.cancel()
            await asyncio.gather(beat, return_exceptions=True)
