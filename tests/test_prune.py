"""rt.prune deletes finished runs and everything saved for them, and nothing else."""

import asyncio
import os
import uuid

import pytest

from strands_workflow import WorkflowRuntime

PG = os.environ.get("STRANDS_WORKFLOW_TEST_DB")


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.skipif(not PG, reason="no Postgres"))])
def url(request, tmp_path):
    if request.param == "sqlite":
        yield f"sqlite:///{tmp_path}/runs.db"
        return
    import psycopg

    schema = f"prune_{uuid.uuid4().hex[:8]}"  # a schema of its own, so other data in the database is untouched
    with psycopg.connect(PG, autocommit=True) as db:
        db.execute(f"CREATE SCHEMA {schema}")
    try:
        yield f"{PG}{'&' if '?' in PG else '?'}options=-csearch_path%3D{schema}"
    finally:
        with psycopg.connect(PG, autocommit=True) as db:
            db.execute(f"DROP SCHEMA {schema} CASCADE")


async def test_prune(url):
    rt = WorkflowRuntime(url)

    @rt.workflow
    async def quick(run, _):
        return await run.step("only", lambda: _done())

    @rt.workflow
    async def parked(run, _):
        await run.step("before", lambda: _done())
        return await run.wait_for("go")

    try:
        for run_id in ("done-1", "done-2"):
            await rt.start(quick, run_id)
            await rt.run_next()
        await rt.start(parked, "waiting")
        await rt.run_next()
        await rt.start(parked, "stopped")
        await rt.run_next()
        await rt.signal("stopped", "unused", 1)
        await rt.cancel("stopped")

        assert await rt.prune(3600) == 0  # all too recent
        await asyncio.sleep(0.05)  # older_than=0 means ended before now, which a fast machine can tie with
        assert await rt.prune(0, statuses=["cancelled"]) == 1
        assert await rt.status("stopped") is None and await rt.status("done-1")
        assert await rt.prune(0, limit=1) == 1 and await rt.prune(0) == 1 and await rt.prune(0) == 0
        assert (await rt.status("waiting"))["status"] == "waiting"  # never pruned
        with pytest.raises(ValueError):
            await rt.prune(0, statuses=["waiting"])
    finally:
        await rt.store.close()


async def _done():
    return "done"
