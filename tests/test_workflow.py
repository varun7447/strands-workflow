"""Real worker processes and real kills. No API key needed: the model is scripted.

python tests/test_workflow.py                          # SQLite
python tests/test_workflow.py postgresql://u:p@host/db # Postgres (only adds rows, deletes nothing)
"""
import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid

from pydantic import BaseModel
from strands import Agent, ToolContext, tool
from strands.hooks import BeforeToolCallEvent
from strands.models.model import Model
from strands.multiagent import GraphBuilder
from strands.session import FileSessionManager

from strands_workflow import WorkflowRuntime, idempotency_key
from strands_workflow.runtime import _key

LEASE = 1.5
ENV = os.environ


def log(entry):
    with open(ENV["T_LOG"], "a") as f:
        f.write(entry + "\n")


class FakeModel(Model):
    """Each script item is a list of (tool, args) calls, or final text."""

    def __init__(self, who, script):
        self.who, self.script = who, script

    def update_config(self, **k): pass
    def get_config(self): return {"model_id": "fake"}
    async def structured_output(self, *a, **k): yield {}

    async def stream(self, messages, *a, **k):
        n = sum(m["role"] == "assistant" for m in messages)
        item = self.script[n]
        log(f"{self.who}:model{n + 1}")
        yield {"messageStart": {"role": "assistant"}}
        if isinstance(item, str):
            yield {"contentBlockStart": {"start": {}}}
            yield {"contentBlockDelta": {"delta": {"text": item}}}
            yield {"contentBlockStop": {}}
        else:
            for i, (name, args, *tid) in enumerate(item):  # ids repeat every turn, as some providers' do
                yield {"contentBlockStart": {"start": {"toolUse": {
                    "name": name, "toolUseId": tid[0] if tid else f"t{i}"}}}}
                yield {"contentBlockDelta": {"delta": {"toolUse": {"input": json.dumps(args)}}}}
                yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": "end_turn" if isinstance(item, str) else "tool_use"}}
        yield {"metadata": {"usage": {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
                            "metrics": {"latencyMs": 1}}}


@tool(context=True)
async def fast(x: str, tool_context: ToolContext) -> str:
    """Fast."""
    log("tool:fast")
    tool_context.agent.state.set("ticket", "T-1")
    return "ok"


@tool
async def slow(x: str) -> str:
    """Slow."""
    log("tool:slow-start")
    if ENV.get("HANG"):
        await asyncio.sleep(float(ENV["HANG"]))
    log("tool:slow-done")
    return "ok"


async def pipeline(run, task):
    def agent(name, script, tools=()):
        return Agent(model=FakeModel(name, script), tools=list(tools), callback_handler=None,
                     plugins=[run.durable(name)])
    a = str(await agent("a1", ["plan"]).invoke_async(task)).strip()
    two = agent("a2", [[("fast", {"x": "1"}), ("slow", {"x": "2"})], "code"], [fast, slow])
    b = str(await two.invoke_async(a)).strip()
    c = str(await agent("a3", ["review"]).invoke_async(b)).strip()
    return [a, b, c, two.state.get("ticket")]


@tool
async def deploy(env: str) -> str:
    """Deploy."""
    log(f"deploy:{env}")
    if ENV.get("HANG"):
        await asyncio.sleep(float(ENV["HANG"]))
    return f"deployed {env}"


@tool(context=True)
async def ask(q: str, tool_context: ToolContext) -> str:
    """Ask a person."""
    answer = tool_context.interrupt("question", reason=q)
    log(f"answered:{answer}")
    return answer


@tool(context=True)
async def halt(tool_context: ToolContext) -> str:
    """Stop the agent."""
    tool_context.agent.cancel(message="halted", after_current_tools=True)
    return "ok"


class Out(BaseModel):
    x: int


def make(run, name, script, tools=(), approve=(), plugin=True, **kw):
    return Agent(model=FakeModel(name, script), tools=list(tools), callback_handler=None, name=name,
                 plugins=[run.durable(name, approve=approve)] if plugin else None, **kw)


async def gated(run, task):
    """Two free-standing approvals in one turn next to a free tool, then one more in the next turn."""
    agent = make(run, "ops", [
        [("deploy", {"env": "a"}), ("deploy", {"env": "b"}), ("fast", {"x": "1"})],
        [("deploy", {"env": "c"})], "done"], [deploy, fast], approve={"deploy"})
    result = await run.invoke(agent, "go")
    return [c["toolResult"]["content"][0]["text"] for m in agent.messages for c in m["content"] if "toolResult" in c]


async def single(run, task):
    agent = make(run, "ops", [[("deploy", {"env": "a"})], "done"], [deploy],
                 approve=lambda name, args: args["env"] == "a")
    return str(await run.invoke(agent, "go")).strip()


async def asking(run, task):
    agent = make(run, "ops", [[("ask", {"q": "one?"})], [("ask", {"q": "two?"})], "done"], [ask])
    await run.invoke(agent, "go")
    return [c["toolResult"]["content"][0]["text"] for m in agent.messages for c in m["content"] if "toolResult" in c]


async def hooked(run, task):
    agent = make(run, "ops", [[("fast", {"x": "1"})], [("fast", {"x": "2"})], "done"], [fast])
    agent.add_hook(lambda e: log(f"hook:{e.interrupt('ok', reason=e.tool_use['input'])}"), BeforeToolCallEvent)
    return str(await run.invoke(agent, "go")).strip()


def diamond(run, left, right, **kw):
    b = GraphBuilder()
    b.add_node(make(run, "start", ["s"], plugin=False), "start")  # attached automatically
    b.add_node(left, "left")
    b.add_node(right, "right")
    b.add_node(make(run, "end", ["e"], plugin=False), "end")
    for x, y in (("start", "left"), ("start", "right"), ("left", "end"), ("right", "end")):
        b.add_edge(x, y, condition=both if y == "end" else None)
    return b.set_max_node_executions(10).build()


def both(state):
    return {"left", "right"} <= set(state.results)


def order(result):
    return [n.node_id for n in result.execution_order]


async def graph_crash(run, task):
    g = diamond(run, make(run, "left", [[("fast", {"x": "1"})], "l"], [fast], plugin=False),
                make(run, "right", [[("slow", {"x": "1"})], "r"], [slow], plugin=False))
    result = await run.invoke(g, task)
    return [sorted(order(result)), str(result.results["end"].result).strip()]


async def graph_gate(run, task):
    g = diamond(run, make(run, "left", [[("fast", {"x": "1"})], "l"], [fast], plugin=False),
                make(run, "right", [[("deploy", {"env": "p"})], "r"], [deploy], approve={"deploy"}))
    return order(await run.invoke(g, task))[-1]


async def graph_loop(run, task):
    """write -> review -> write until the second review passes; review is a nested graph."""
    inner = GraphBuilder()
    inner.add_node(make(run, "review", ["no", "yes"], plugin=False), "r")
    inner = inner.set_graph_id("inner").set_max_node_executions(5).build()
    b = GraphBuilder()
    b.add_node(make(run, "write", ["v1", "v2"], plugin=False), "write")
    b.add_node(inner, "review")
    b.add_node(make(run, "ship", [[("slow", {"x": "1"})], "shipped"], [slow], plugin=False), "ship")
    b.add_edge("write", "review")
    verdict = lambda s: str(s.results["review"].get_agent_results()[0]).strip()
    b.add_edge("review", "write", condition=lambda s: verdict(s) == "no")
    b.add_edge("review", "ship", condition=lambda s: verdict(s) == "yes")
    b.set_entry_point("write")
    return order(await run.invoke(b.set_max_node_executions(10).build(), task))


@tool
async def die(x: str) -> str:
    """Breaks the graph node through a hook."""
    return "ok"


async def graph_fail(run, task):
    end = make(run, "right", [[("die", {"x": "1"})], "r"], [die], plugin=False)
    def boom(e: BeforeToolCallEvent):
        if ENV.get("BREAK"):
            raise ValueError("boom")
    end.add_hook(boom, BeforeToolCallEvent)
    g = diamond(run, make(run, "left", ["l"], plugin=False), end)
    return len(order(await run.invoke(g, task)))


async def replayed(run, task):
    """Finish two agents, then crash: the replay must not call either model again."""
    a = await run.invoke(make(run, "so", [[("Out", {"x": 7})]], structured_output_model=Out), "go")
    b = await run.invoke(make(run, "halt", [[("halt", {})]], [halt]), "go")
    dup = make(run, "dup", [[("deploy", {"env": "1"}, "same"), ("deploy", {"env": "2"}, "same")], "done"], [deploy])
    await run.invoke(dup, "go")
    if ENV.get("BREAK"):
        raise ValueError("boom")
    return [a.structured_output.x, b.stop_reason]


async def as_tool(run, task):
    """The same agent used as a tool twice: each call must keep its own saved answer."""
    helper = make(run, "helper", ["answer"])
    n = {"calls": 0}
    real = helper.model.stream
    async def stream(messages, *a, **k):
        async for e in real(messages, *a, **k):
            text = e.get("contentBlockDelta", {}).get("delta", {}).get("text")
            if text:
                asked = messages[-1]["content"][0]["text"]
                e = {"contentBlockDelta": {"delta": {"text": f"answer to {asked}"}}}
            yield e
    helper.model.stream = stream
    boss = make(run, "boss", [[("helper", {"input": "q1"})], [("helper", {"input": "q2"}), ("slow", {"x": "1"})], "done"],
                [helper.as_tool(), slow])
    await run.invoke(boss, "go")
    return sorted(c["toolResult"]["content"][0]["text"].strip() for m in boss.messages for c in m["content"]
                  if "toolResult" in c)


class HarnessModel(FakeModel):
    """Parent delegates; the child, which has no subagent history, tries to deploy."""
    async def stream(self, messages, tool_specs=None, system_prompt=None, **k):
        child = "CHILD" in str(messages[0]["content"])
        self_ = FakeModel("child" if child else "parent", [[("deploy", {"env": "p"})], "child done"] if child else [
            [("subagent", {"task": "CHILD deploy it"}, "s1")], "all done"])
        async for e in self_.stream(messages):
            yield e


async def harness_sub(run, task):
    """A harness sub-agent must not get around its parent's approval rule."""
    agent = run.harness("lead", approve={"deploy"}, model=HarnessModel("h", []), tools=[deploy], skills=False,
                        builtin_tools={"*": False, "subagent": True}, builtin_plugins=[], callback_handler=None)
    return str(await run.invoke(agent, "go")).strip()


@tool
async def picture(x: str) -> dict:
    """Returns bytes, which can't be saved yet."""
    log("picture")
    return {"status": "success", "content": [{"image": {"format": "png", "source": {"bytes": b"x"}}}]}


async def image(run, task):
    await run.invoke(make(run, "ops", [[("picture", {"x": "1"})], "done"], [picture]), "go")


async def background(run, task):
    await run.invoke(make(run, "bg", ["x"], background_tasks=True), "go")


SHARED = []


async def misuse(run, task):
    """Every unsafe setup must be refused, not silently replayed wrong."""
    problems = []
    def expect(fn):
        try:
            fn()
        except (ValueError, NotImplementedError, TypeError) as e:
            problems.append(type(e).__name__)
    if not SHARED:
        other = type("R", (), {})()
        SHARED.append(make(run, "x", ["x"], plugin=False))
        SHARED[0]._workflow_run = other
    b = GraphBuilder(); b.add_node(SHARED[0], "n")
    expect(lambda: run._attach(b.set_max_node_executions(1).build()))
    expect(lambda: run._attach(make(run, "y", ["y"], plugin=False)))
    expect(lambda: run._attach(object()))
    expect(lambda: make(run, "z", ["z"], session_manager=FileSessionManager("s", storage_dir=ENV["T_LOG"] + "-s")))
    expect(lambda: run.durable("w", approve="deploy"))
    return problems


async def effect(name):
    log(name)
    return name


async def approval(run, task):
    await run.step("draft", lambda: effect("draft"))
    answer = await run.wait_for("approve")
    await run.step("ship", lambda: effect("ship"))
    return answer


async def limited(run, task):
    first = await run.wait_for("a", timeout=2, default="reject")
    log(f"first:{first}")
    return [first, await run.wait_for("b")]


async def either(run, task):
    name, value = await run.wait_any(["approve", "reject"], timeout=task, default="none")
    log(f"either:{name}:{value}")
    return [name, value]


async def keyed(run, task):
    async def charge():
        log(f"charge:{idempotency_key()}")
        if ENV.get("HANG"):
            await asyncio.sleep(float(ENV["HANG"]))
        return "charged"

    return await run.step("charge", charge)


async def swallowed(run, task):
    try:
        answer = await run.wait_for("ok")
    except Exception:
        answer = "fallback"
    await run.step("after", lambda: effect("after"))
    return answer


async def sleepy(run, task):
    await asyncio.sleep(30)


async def flaky(run, task):
    await run.step("first", lambda: effect("first"))
    if ENV.get("BREAK"):
        raise ValueError("boom")
    return "ok"


async def poison(run, task):
    log("poison")
    os._exit(1)


async def unsaveable(run, task):
    return object()


def runtime():
    rt = WorkflowRuntime(ENV["T_URL"], version=ENV["T_VERSION"], lease=LEASE, max_crashes=2)
    for fn in (pipeline, approval, limited, either, keyed, swallowed, sleepy, flaky, poison, unsaveable, gated, single, asking, hooked,
               graph_crash, graph_gate, graph_loop, graph_fail, replayed, misuse,
               as_tool, harness_sub, background, image):
        rt.workflow(fn)
    return rt


# ---- helpers (parent process) ----
def worker(**env):
    """Drains everything claimable, then exits."""
    return subprocess.Popen([sys.executable, __file__, "--worker"], env={**ENV, **env})


def drain(**env):
    assert worker(**env).wait(60) in (0, 1)


def call(method, *args, **kw):
    async def go():
        rt = runtime()
        try:
            return await getattr(rt, method)(*args, **kw)
        finally:
            await rt.store.close()
    return asyncio.run(go())


def effects():
    return open(ENV["T_LOG"]).read().split() if os.path.exists(ENV["T_LOG"]) else []


def wait_for(entry):
    end = time.time() + 20
    while entry not in effects():
        assert time.time() < end, f"never saw {entry}"
        time.sleep(0.05)
    time.sleep(0.4)


def once(*names):
    for n in names:
        assert effects().count(n) == 1, (n, effects())


ALL = ["a1:model1", "a2:model1", "tool:fast", "tool:slow-done", "a2:model2", "a3:model1"]


# ---- tests ----
def t_killed_worker_resumes(r):
    assert call("start", "pipeline", r, "go") and not call("start", "pipeline", r, "go")
    p = worker(HANG="60"); wait_for("tool:slow-start"); p.kill(); p.wait()
    drain()
    assert call("status", r)["status"] == "running"  # dead worker's lease not expired yet
    time.sleep(LEASE); drain()
    s = call("status", r)
    assert s["status"] == "completed" and s["result"] == ["plan", "code", "review", "T-1"], s
    once(*ALL)


def t_many_workers_many_runs(r):
    for i in range(12):
        assert call("start", "approval", f"{r}-{i}")
        assert call("signal", f"{r}-{i}", "approve", i)
    for p in [worker() for _ in range(6)]:
        assert p.wait(60) == 0
    for i in range(12):
        s = call("status", f"{r}-{i}")
        assert s["status"] == "completed" and s["result"] == i, s
    assert effects().count("draft") == 12 and effects().count("ship") == 12, effects()


def t_frozen_worker_cannot_write(r):
    call("start", "pipeline", r, "go")
    p = worker(HANG="3"); wait_for("tool:slow-start"); p.send_signal(signal.SIGSTOP)
    time.sleep(LEASE + 0.5); drain()
    before = call("status", r); assert before["status"] == "completed"
    p.send_signal(signal.SIGCONT); p.wait(60)
    assert call("status", r) == before
    once("a1:model1", "a2:model1", "tool:fast", "a2:model2", "a3:model1")


def t_replaced_owner_is_refused(r):
    async def go():
        rt = runtime(); s = rt.store
        await rt.start("approval", r)
        assert await s.claim_next_run("old", rt.version, ["approval"], 0.05)
        await asyncio.sleep(0.2)
        assert await s.claim_next_run("new", rt.version, ["approval"], 30)
        refused = [await s.save_step(r, "old", "x", 1), await s.renew_lease(r, "old", 30),
                   await s.finish_run(r, "old", "completed")]
        ok = await s.save_step(r, "new", "x", 2)
        saved = await s.load_step(r, "x")
        await s.close()
        assert refused == [False] * 3 and ok and saved == (True, 2), (refused, ok, saved)
    asyncio.run(go())


def t_slow_worker_keeps_run(r):
    call("start", "pipeline", r, "go")
    p = worker(HANG="10"); wait_for("tool:slow-start"); time.sleep(LEASE + 0.3)
    before = call("status", r); drain(); after = call("status", r)
    assert before["status"] == after["status"] == "running" and before["owner"] == after["owner"], (before, after)
    p.wait(60); assert call("status", r)["status"] == "completed", call("status", r); once(*ALL)


def t_approval_survives_restart(r):
    call("start", "approval", r); drain(); drain()
    assert call("status", r)["status"] == "waiting" and effects() == ["draft"]
    assert call("signal", r, "approve", "yes") and not call("signal", r, "approve", "no")
    drain()
    assert call("status", r)["result"] == "yes" and effects() == ["draft", "ship"]


def t_wait_with_a_limit(r):
    call("start", "limited", r); drain(); time.sleep(0.5); drain()
    assert call("status", r)["status"] == "waiting" and effects() == []
    time.sleep(2); drain()  # nobody answered, so a new worker applies the default
    assert effects()[0] == "first:reject" and call("status", r)["waiting_for"] == "b"
    call("signal", r, "a", "approve"); call("signal", r, "b", 1); drain()  # too late for a
    assert call("status", r)["result"] == ["reject", 1], call("status", r)
    call("start", "limited", r + "-ok"); drain(); call("signal", r + "-ok", "a", "approve"); drain()
    call("signal", r + "-ok", "b", 2); time.sleep(2.2); drain()  # an answer in time outlives the limit
    assert call("status", r + "-ok")["result"] == ["approve", 2]


def t_deadlines(r):
    call("start", "sleepy", r, timeout=2); call("start", "approval", r + "-w", timeout=2)
    drain(); time.sleep(2.5); drain()
    assert call("status", r)["status"] == "timed_out"
    assert call("status", r + "-w")["status"] == "waiting"  # time parked does not count toward the limit
    call("signal", r + "-w", "approve", True); drain()
    assert call("status", r + "-w")["status"] == "completed"


def t_wait_any(r):
    call("start", "either", r); drain()
    call("signal", r, "unrelated", 1); drain()  # another name doesn't wake it
    assert call("status", r)["status"] == "waiting" and not any(e.startswith("either") for e in effects())
    call("signal", r, "reject", "no"); drain()
    call("signal", r, "approve", "yes"); drain()  # too late: the outcome is saved
    s = call("status", r); assert s["status"] == "completed" and s["result"] == ["reject", "no"], s
    call("start", "either", r + "-early"); call("signal", r + "-early", "reject", "first")
    time.sleep(0.05); call("signal", r + "-early", "approve", "second"); drain()
    assert call("status", r + "-early")["result"] == ["reject", "first"]  # earliest wins, not list order
    call("start", "either", r + "-t", 1); drain(); time.sleep(1.5); drain()
    assert call("status", r + "-t")["result"] == [None, "none"]


def t_idempotency_key_survives_a_crash(r):
    call("start", "keyed", r)
    p = worker(HANG="60"); wait_for(f"charge:{_key(r, 'charge')}"); p.kill(); p.wait(); time.sleep(LEASE); drain()
    assert call("status", r)["result"] == "charged"
    assert effects() == [f"charge:{_key(r, 'charge')}"] * 2, effects()  # ran twice, with the same key both times


def t_caught_park_still_parks(r):
    call("start", "swallowed", r); drain()
    assert call("status", r)["status"] == "waiting" and "after" not in effects()
    call("signal", r, "ok", "yes"); drain()
    s = call("status", r); assert s["status"] == "completed" and s["result"] == "yes", s; once("after")


def t_wait_uses_database_clock(r):
    call("start", "limited", r); drain(SKEW="120")  # a worker clock ahead must not stretch the 2-second wait
    time.sleep(2.5); drain()
    assert effects().count("first:reject") == 1, effects()
    call("start", "limited", r + "-b"); drain(); time.sleep(2.5)
    drain(SKEW="-120")  # nor may one behind make the run spin
    assert effects().count("first:reject") == 2, effects()


def t_retry_keeps_saved_steps(r):
    call("start", "flaky", r); drain(BREAK="1")
    s = call("status", r); assert s["status"] == "failed" and "boom" in s["error"], s
    assert call("retry", r); drain()
    assert call("status", r)["status"] == "completed"; once("first")


def t_crash_loop_is_stopped(r):
    call("start", "poison", r)
    for _ in range(5):
        drain(); time.sleep(LEASE + 0.2)
    s = call("status", r); assert s["status"] == "failed", s
    assert effects().count("poison") == 3, effects()


def t_unsaveable_result_fails(r):
    call("start", "unsaveable", r); drain()
    assert call("status", r)["status"] == "failed"


def pending(r):
    return {str(i.get("input") or i["reason"]): i for i in call("approvals", r)}


def t_tool_approvals(r):
    call("start", "gated", r); drain()
    p = pending(r)
    assert len(p) == 2 and effects().count("tool:fast") == 1 and not any("deploy" in e for e in effects()), (p, effects())
    a, b = p["{'env': 'a'}"], p["{'env': 'b'}"]
    assert a["tool"] == "deploy" and a["agent"] == "ops" and a["kind"] == "approval", a
    assert not call("approve", r, "made-up") and not call("respond", r, a["id"], True)
    last, first = sorted([a, b], key=lambda i: i["id"], reverse=True)
    assert call("approve", r, last["id"], by="varun"); drain()
    assert list(pending(r).values())[0]["id"] == first["id"] and not any("deploy" in e for e in effects())
    assert call("approve", r, first["id"]) and not call("reject", r, first["id"]); drain()
    p = pending(r); assert list(p) == ["{'env': 'c'}"], p  # same tool id as before, still asks again
    assert call("reject", r, p["{'env': 'c'}"]["id"], comment="freeze"); drain()
    s = call("status", r); assert s["status"] == "completed", s
    assert sorted(s["result"])[1:] == ["deployed a", "deployed b", "ok"] and "freeze" in sorted(s["result"])[0], s
    once("ops:model1", "ops:model2", "ops:model3", "tool:fast", "deploy:a", "deploy:b"); assert "deploy:c" not in effects()


def t_waits_for_every_approval(r):
    """Answering one of two open approvals must not wake the run, or the other one drops out of approvals()."""
    call("start", "gated", r); drain()
    p = pending(r); woke_on = call("status", r)["waiting_for"]
    first = next(i for i in p.values() if i["id"] == woke_on); other = next(i for i in p.values() if i is not first)
    assert call("approve", r, first["id"])
    assert call("run_next") is None, "woke with an approval still open"
    assert [i["id"] for i in call("approvals", r)] == [other["id"]]
    assert call("approve", r, other["id"]); drain()
    assert list(pending(r)) == ["{'env': 'c'}"]; once("ops:model1", "ops:model2", "deploy:a", "deploy:b")


def t_approval_survives_crash(r):
    call("start", "single", r); drain()
    assert call("approve", r, list(pending(r).values())[0]["id"])
    p = worker(HANG="60"); wait_for("deploy:a"); p.kill(); p.wait(); time.sleep(LEASE); drain()
    assert call("status", r)["status"] == "completed" and not pending(r)
    assert effects().count("deploy:a") == 2; once("ops:model1")  # killed before saving, so it ran again


def t_tool_asks_a_question(r):
    call("start", "asking", r)
    for q, answer in (("one?", "1"), ("two?", "2")):
        drain(); p = pending(r); assert list(p) == [str({"q": q})] and list(p.values())[0]["reason"] == q, p
        assert call("respond", r, list(p.values())[0]["id"], answer)
    drain(); assert call("status", r)["result"] == ["1", "2"]; once("ops:model1", "ops:model2", "answered:1")


def t_hook_interrupts(r):
    call("start", "hooked", r)
    for answer in ("y1", "y2"):
        drain(); p = list(pending(r).values()); assert len(p) == 1, p
        assert call("respond", r, p[0]["id"], answer)
    drain(); assert call("status", r)["status"] == "completed"; assert effects().count("tool:fast") == 2


def t_graph_resumes_after_kill(r):
    call("start", "graph_crash", r, "go")
    p = worker(HANG="60"); wait_for("tool:slow-start"); p.kill(); p.wait(); time.sleep(LEASE); drain()
    s = call("status", r); assert s["result"] == [["end", "left", "right", "start"], "e"], s
    once("start:model1", "left:model1", "tool:fast", "left:model2", "right:model1", "tool:slow-done", "end:model1")


def t_graph_approval(r):
    call("start", "graph_gate", r, "go"); drain()
    p = list(pending(r).values()); assert len(p) == 1 and p[0]["agent"] == "right", p
    assert "left:model2" in effects() and "end:model1" not in effects()  # the other branch finished
    call("approve", r, p[0]["id"]); drain()
    assert call("status", r)["result"] == "end"
    once("start:model1", "left:model1", "tool:fast", "left:model2", "right:model1", "deploy:p", "end:model1")


def t_graph_loop_and_nested(r):
    call("start", "graph_loop", r, "go")
    p = worker(HANG="60"); wait_for("tool:slow-start"); p.kill(); p.wait(); time.sleep(LEASE); drain()
    s = call("status", r); assert s["result"] == ["write", "review", "write", "review", "ship"], s
    once("write:model1", "write:model2", "review:model1", "review:model2", "ship:model1", "ship:model2")


def t_graph_failure_can_retry(r):
    call("start", "graph_fail", r, "go"); drain(BREAK="1")
    assert call("status", r)["status"] == "failed"
    assert call("retry", r); drain()
    assert call("status", r)["result"] == 4, call("status", r); once("start:model1", "left:model1", "right:model1")


def t_replay_keeps_output_and_stop(r):
    call("start", "replayed", r); drain(BREAK="1"); call("retry", r); drain()
    s = call("status", r); assert s["result"] == [7, "cancelled"], s
    once("so:model1", "halt:model1", "dup:model1", "deploy:1", "deploy:2")


def t_unsafe_setups_are_refused(r):
    call("start", "misuse", r); drain()
    s = call("status", r)
    assert s["result"] == ["ValueError", "ValueError", "NotImplementedError", "ValueError", "TypeError"], s


def t_agent_as_tool_twice(r):
    call("start", "as_tool", r)
    p = worker(HANG="60"); wait_for("tool:slow-start"); p.kill(); p.wait(); time.sleep(LEASE); drain()
    s = call("status", r); assert s["result"] == ["answer to q1", "answer to q2", "ok"], s
    once("boss:model1", "boss:model2", "boss:model3"); assert effects().count("helper:model1") == 2, effects()


def t_harness_subagent_needs_approval(r):
    call("start", "harness_sub", r); drain()
    p = list(pending(r).values()); assert len(p) == 1 and p[0]["tool"] == "deploy", (p, call("status", r))
    assert "deploy:p" not in effects()
    assert call("approve", r, p[0]["id"]); drain()
    s = call("status", r); assert s["status"] == "completed" and s["result"] == "all done", (s, pending(r))
    once("parent:model1", "child:model1", "deploy:p", "child:model2", "parent:model2")


def t_background_tasks_refused(r):
    call("start", "background", r); drain()
    s = call("status", r); assert s["status"] == "failed" and "background" in s["error"].lower(), s


def t_unsaveable_tool_result_stops_the_run(r):
    call("start", "image", r); drain()
    s = call("status", r); assert s["status"] == "failed" and "bytes" in s["error"], s
    assert effects() == ["ops:model1", "picture"], effects()  # the model never saw a made-up tool error


def t_store_outage_after_a_tool(r):
    async def go():
        rt = runtime(); await rt.start("single", r); await rt.run_next()
        assert await rt.approve(r, (await rt.approvals(r))[0]["id"])
        real = rt.store.save_step
        async def broken(run_id, owner, name, result):
            if "-tool-" in name:
                raise OSError("database went away")
            return await real(run_id, owner, name, result)
        rt.store.save_step = broken
        await rt.run_next()
        assert (await rt.status(r))["status"] == "running" and "ops:model2" not in effects()
        rt.store.save_step = real
        await asyncio.sleep(LEASE + 0.2); await rt.run_next()
        assert (await rt.status(r))["status"] == "completed"; await rt.store.close()
    asyncio.run(go()); once("ops:model1", "ops:model2"); assert effects().count("deploy:a") == 2


def t_cancel(r):
    call("start", "pipeline", r, "go"); p = worker(HANG="60"); wait_for("tool:slow-start")
    assert call("cancel", r) and not call("cancel", r)
    p.wait(15)  # the worker drops the run
    assert call("status", r)["status"] == "cancelled" and "tool:slow-done" not in effects()
    assert call("retry", r); drain(); assert call("status", r)["status"] == "completed"; once(*ALL)


def t_command_line(r):
    app = ENV["T_LOG"] + "_app.py"
    with open(app, "w") as f:
        f.write(f"import sys; sys.path.insert(0, {os.path.dirname(os.path.abspath(__file__))!r})\n"
                "from test_workflow import runtime\nrt = runtime()\n")
    def cli(*args, ok=True):
        done = subprocess.run([sys.executable, "-m", "strands_workflow.cli", *args], capture_output=True, text=True,
                              env={**ENV, "STRANDS_WORKFLOW_DB": ENV["T_URL"]})
        assert (done.returncode == 0) == ok, (args, done.stdout, done.stderr)
        return done.stdout + done.stderr
    cli("start", app, "gated", r, "--input", '{"a": 1}'); cli("start", app, "gated", r, ok=False)
    w = subprocess.Popen([sys.executable, "-m", "strands_workflow.cli", "worker", app + ":rt"], stdout=subprocess.PIPE)
    def until(text, *args):
        end = time.time() + 20
        while text not in (out := cli(*args)):
            assert time.time() < end, out
            time.sleep(0.2)
        return out
    try:
        out = until('"env": "b"', "approvals", r)
        assert "Several" in cli("approve", r, ok=False)
        for line in out.strip().splitlines():
            cli("approve", r, line.split()[1])
        until('"env": "c"', "approvals", r)
        assert 'Rejected: deploy {"env": "c"}' in cli("reject", r, "--comment", "freeze")
        until('"completed"', "show", r); assert r in cli("runs", "--status", "completed")
        cli("cancel", r, ok=False); cli("retry", r, ok=False)
    finally:
        w.terminate(); assert w.wait(10) == 0


async def drain_all():
    rt = runtime()
    async def loop():
        while await rt.run_next():
            pass
    await asyncio.gather(loop(), loop())
    await rt.store.close()


if __name__ == "__main__":
    if sys.argv[1:] == ["--worker"]:
        if ENV.get("SKEW"):  # this worker's own clock is wrong by SKEW seconds
            real_time = time.time; time.time = lambda: real_time() + float(ENV["SKEW"])
        asyncio.run(drain_all())
        sys.exit()
    tmp = tempfile.mkdtemp()
    ENV["T_URL"] = sys.argv[1] if len(sys.argv) > 1 else f"sqlite:///{tmp}/runs.db"
    failed = 0
    for name, test in list(globals().items()):
        if name.startswith("t_") and ENV.get("ONLY", "") in name:
            ENV["T_VERSION"] = uuid.uuid4().hex  # keeps each test's runs separate
            ENV["T_LOG"] = f"{tmp}/{name}.log"
            try:
                test(uuid.uuid4().hex); print("PASS", name, flush=True)
            except Exception as e:
                failed += 1; print("FAIL", name, repr(e)[:700], flush=True)
    shutil.rmtree(tmp)
    sys.exit(bool(failed))
