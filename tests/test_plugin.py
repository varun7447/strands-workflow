"""Fast checks that need no worker process."""

import asyncio
import time

import pytest

from strands_workflow import (
    DurablePlugin,
    Run,
    SQLiteStore,
    Suspended,
    WorkflowPlugin,
    WorkflowRuntime,
    open_store,
)
from strands_workflow.runtime import _claim_object, _diff


def test_plugin_name_and_template_alias():
    assert WorkflowPlugin is DurablePlugin and DurablePlugin.name == "durable"


def test_open_store_urls(tmp_path):
    assert isinstance(open_store(f"sqlite:///{tmp_path}/runs.db"), SQLiteStore)
    for bad in ("sqlite:///", "mysql://x/y", "runs.db"):
        with pytest.raises(ValueError):
            open_store(bad)
    with pytest.raises(ValueError):
        open_store("sqlite:///:memory:")


def test_diff():
    assert _diff({"a": 1, "b": 2}, {"a": 1, "b": 3, "c": 4}) == {"set": {"b": 3, "c": 4}, "deleted": []}
    assert _diff({"a": 1}, {}) == {"set": {}, "deleted": ["a"]}


def test_suspended_carries_what_it_waits_for():
    e = Suspended("approve", [{"id": "x"}], wake_at=12.5)
    assert (e.waiting_for, e.interrupts, e.wake_at, str(e)) == ("approve", [{"id": "x"}], 12.5, "approve")


def _run(tmp_path):
    record = {"id": "r1", "input": None}
    return Run(SQLiteStore(f"{tmp_path}/runs.db"), record, "owner", 30, time.monotonic())


async def test_misuse_is_refused(tmp_path):
    run = _run(tmp_path)
    with pytest.raises(TypeError):
        run.durable("ops", approve="deploy")
    run.durable("ops")
    with pytest.raises(ValueError):
        run.durable("ops")

    class WithSession:
        session_manager = object()

    with pytest.raises(ValueError):
        _claim_object(WithSession(), run)


async def test_a_stopped_worker_stops_during_a_run(tmp_path):
    rt = WorkflowRuntime(f"sqlite:///{tmp_path}/runs.db", lease=5)
    busy = asyncio.Event()

    @rt.workflow
    async def slow(run, _):
        busy.set()
        await asyncio.sleep(60)

    await rt.start(slow, "r1")
    worker = asyncio.create_task(rt.work(concurrency=1, poll=0.05))
    await asyncio.wait_for(busy.wait(), 5)
    started = time.monotonic()
    worker.cancel()
    done, _ = await asyncio.wait({worker}, timeout=2)
    assert done and time.monotonic() - started < 2
    assert (await rt.status("r1"))["status"] == "running"  # not finished: another worker picks it up after the lease
