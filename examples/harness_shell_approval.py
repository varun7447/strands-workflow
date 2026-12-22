"""A Strands harness agent whose shell commands each need a person's approval.

    pip install "strands-workflow[harness]"
    python examples/harness_shell_approval.py

It runs one harmless command, echo, after you approve it here in the script.
"""

import asyncio
import tempfile

from _scripted import ScriptedModel

from strands_workflow import WorkflowRuntime

rt = WorkflowRuntime(f"sqlite:///{tempfile.mkdtemp()}/runs.db")


@rt.workflow
async def fix(run, task):
    model = ScriptedModel([("shell", {"command": "echo fixed"})], "Done.")
    agent = run.harness(
        "builder",
        approve={"shell"},
        model=model,
        skills=False,
        builtin_tools={"*": False, "shell": True},
        builtin_plugins=[],
        callback_handler=None,
        instructions="Fix the failing test.",
    )
    return str(await run.invoke(agent, task)).strip()


async def main():
    await rt.start(fix, "fix-1", "Make the build green")
    await rt.run_next()
    for item in await rt.approvals("fix-1"):
        print(f"Waiting for approval: {item['tool']} {item['input']}")
        await rt.approve("fix-1", item["id"], by="varun")
    await rt.run_next()
    print("Result:", (await rt.status("fix-1"))["result"])


asyncio.run(main())
