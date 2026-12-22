"""A Graph that runs tests and a security scan in parallel, then ships when both are done. Every node is saved.

python examples/graph_parallel_branch.py
"""

import asyncio
import tempfile

from _scripted import ScriptedModel
from strands import Agent
from strands.multiagent import GraphBuilder

from strands_workflow import WorkflowRuntime

rt = WorkflowRuntime(f"sqlite:///{tempfile.mkdtemp()}/runs.db")


def agent(text):
    return Agent(model=ScriptedModel(text), callback_handler=None)


def both_done(state):
    return {"tests", "scan"} <= set(state.results)


@rt.workflow
async def check(run, change):
    # Build the graph inside the workflow. Its nodes become durable by themselves, named check/<node>.
    b = GraphBuilder()
    b.add_node(agent("Plan: run tests and a scan."), "plan")
    b.add_node(agent("Tests: 42 passed."), "tests")
    b.add_node(agent("Scan: no critical findings."), "scan")
    b.add_node(agent("Ready to ship."), "ship")
    b.add_edge("plan", "tests")
    b.add_edge("plan", "scan")
    b.add_edge("tests", "ship", condition=both_done)
    b.add_edge("scan", "ship", condition=both_done)
    graph = b.set_graph_id("check").set_max_node_executions(10).build()
    result = await run.invoke(graph, f"Check {change}")
    return [node.node_id for node in result.execution_order]


async def main():
    await rt.start(check, "check-1", "PR #42")
    await rt.run_next()
    print("Order:", (await rt.status("check-1"))["result"])


asyncio.run(main())
