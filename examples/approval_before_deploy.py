"""An agent runs the tests on its own, but a person approves the deploy. The run waits in the database, not in memory.

python examples/approval_before_deploy.py
"""

import asyncio
import tempfile

from _scripted import ScriptedModel
from strands import Agent, tool

from strands_workflow import WorkflowRuntime

rt = WorkflowRuntime(f"sqlite:///{tempfile.mkdtemp()}/runs.db")


@tool
def run_tests(suite: str) -> str:
    """Run a test suite."""
    return f"{suite}: 42 passed"


@tool
def deploy(env: str) -> str:
    """Deploy to an environment. Give real deploys an idempotency key: after a crash, a tool can run twice."""
    return f"deployed to {env}"


@rt.workflow
async def release(run, change):
    model = ScriptedModel([("run_tests", {"suite": "unit"})], [("deploy", {"env": "staging"})], "Shipped.")
    agent = Agent(
        model=model,
        tools=[run_tests, deploy],
        callback_handler=None,
        plugins=[run.durable("releaser", approve={"deploy"})],
    )
    return str(await run.invoke(agent, f"Test and ship {change}")).strip()


async def main():
    await rt.start(release, "release-1", "PR #42")
    await rt.run_next()  # runs until the deploy needs a person, then lets go of the run
    for item in await rt.approvals("release-1"):
        print(f"Waiting for approval: {item['tool']} {item['input']}")
        await rt.approve("release-1", item["id"], by="varun", comment="Looks good")
    await rt.run_next()  # any worker can continue it, even after a restart
    print("Result:", (await rt.status("release-1"))["result"])


asyncio.run(main())
