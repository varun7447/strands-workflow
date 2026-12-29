"""run.step retries and idempotency keys, in one process."""

import sys
from pathlib import Path

import pytest
from strands import Agent, tool

from strands_workflow import Retry, WorkflowRuntime, idempotency_key

sys.path.insert(0, str(Path(__file__).parents[1] / "examples"))
from _scripted import ScriptedModel  # noqa: E402

FAST = dict(initial_delay=0.01, max_delay=0.02)


@pytest.fixture
def rt(tmp_path):
    return WorkflowRuntime(f"sqlite:///{tmp_path}/runs.db")


async def finish(rt, workflow, run_id="r1"):
    await rt.start(workflow, run_id)
    await rt.run_next()
    return await rt.status(run_id)


async def test_a_failing_step_is_retried_until_it_works(rt):
    tries = []

    @rt.workflow
    async def flaky(run, _):
        async def call():
            tries.append(idempotency_key())
            if len(tries) < 3:
                raise ConnectionError("provider hiccup")
            return "ok"

        return await run.step("call", call, retry=Retry(attempts=3, **FAST))

    s = await finish(rt, flaky)
    assert s["status"] == "completed" and s["result"] == "ok"
    assert len(tries) == 3 and len(set(tries)) == 1  # one key for every attempt


async def test_the_error_reaches_the_workflow_after_the_last_attempt(rt):
    tries = []

    @rt.workflow
    async def broken(run, _):
        async def call():
            tries.append(1)
            raise ConnectionError("still down")

        return await run.step("call", call, retry=Retry(attempts=2, **FAST))

    s = await finish(rt, broken)
    assert s["status"] == "failed" and "still down" in s["error"] and len(tries) == 2


async def test_only_the_listed_errors_are_retried(rt):
    tries = []

    @rt.workflow
    async def wrong(run, _):
        async def call():
            tries.append(1)
            raise TypeError("a bug, not a hiccup")

        return await run.step("call", call, retry=Retry(attempts=5, on=(ConnectionError,), **FAST))

    s = await finish(rt, wrong)
    assert s["status"] == "failed" and len(tries) == 1


async def test_a_step_without_retry_runs_once(rt):
    tries = []

    @rt.workflow
    async def once(run, _):
        async def call():
            tries.append(1)
            raise ConnectionError("down")

        return await run.step("call", call)

    assert (await finish(rt, once))["status"] == "failed" and len(tries) == 1


def test_retry_settings_are_checked():
    with pytest.raises(ValueError):
        Retry(attempts=0)
    with pytest.raises(ValueError):
        Retry(initial_delay=-1)
    assert 0.5 <= Retry(initial_delay=1, max_delay=60).delay(1) <= 1
    assert Retry(initial_delay=1, max_delay=5).delay(10) <= 5


def test_idempotency_key_outside_a_step_is_an_error():
    with pytest.raises(RuntimeError, match="only inside"):
        idempotency_key()


async def test_keys_differ_by_run_and_step_and_match_run_idempotency_key(rt):
    seen = {}

    @rt.workflow
    async def keys(run, _):
        async def record(name):
            seen[(run.id, name)] = idempotency_key()
            assert idempotency_key() == run.idempotency_key(name)

        for name in ("a", "b"):
            await run.step(name, lambda name=name: record(name))

    await finish(rt, keys, "r1")
    await finish(rt, keys, "r2")
    assert len(set(seen.values())) == 4


async def test_a_durable_tool_gets_a_key(rt):
    keys = []

    @tool
    def deploy(env: str) -> str:
        """Deploy."""
        keys.append(idempotency_key())
        return "deployed"

    @rt.workflow
    async def ship(run, _):
        model = ScriptedModel([("deploy", {"env": "prod"})], "done")
        agent = Agent(model=model, tools=[deploy], callback_handler=None, plugins=[run.durable("ops")])
        return str(await run.invoke(agent, "ship")).strip()

    s = await finish(rt, ship)
    assert s["result"] == "done" and len(keys) == 1 and keys[0].startswith("sw-")
