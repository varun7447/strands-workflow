"""strands-workflow: run workers, and see and steer runs from a terminal."""

import argparse
import asyncio
import getpass
import hashlib
import importlib
import importlib.util
import json
import logging
import os
import signal
import sys
from pathlib import Path

from .runtime import WorkflowRuntime, default_url
from .stores import FINISHED


def short(id: str) -> str:
    return hashlib.sha256(id.encode()).hexdigest()[:8]


def load_app(spec: str) -> WorkflowRuntime:
    """app.py, app.py:rt, package.module or package.module:rt"""
    target, _, name = spec.partition(":")
    sys.path.insert(0, os.getcwd())
    if target.endswith(".py"):
        path = Path(target).resolve()
        if not path.exists():
            sys.exit(f"No such file: {target}")
        sys.path.insert(0, str(path.parent))
        module_spec = importlib.util.spec_from_file_location(path.stem, path)
        module = importlib.util.module_from_spec(module_spec)  # type: ignore[arg-type]
        sys.modules[path.stem] = module
        module_spec.loader.exec_module(module)  # type: ignore[union-attr]
    else:
        module = importlib.import_module(target)
    if name:
        found = [getattr(module, name, None)]
    else:
        found = list({id(v): v for v in vars(module).values() if isinstance(v, WorkflowRuntime)}.values())
    if len(found) != 1 or not isinstance(found[0], WorkflowRuntime):
        sys.exit(f"Expected one WorkflowRuntime in {target}; name it like {target}:rt")
    return found[0]


def open_runtime(url: str) -> WorkflowRuntime:
    if url.startswith("sqlite:///") and not Path(url.removeprefix("sqlite:///")).exists():
        sys.exit(f"No database at {url}. Set STRANDS_WORKFLOW_DB or pass --db.")
    return WorkflowRuntime(url)


def parse_age(text: str) -> float:
    """Seconds, or a number with s, m, h or d: 90, 15m, 12h, 30d."""
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    try:
        number, unit = (text[:-1], text[-1]) if text[-1:] in units else (text, "s")
        seconds = float(number) * units[unit]
    except ValueError:
        raise argparse.ArgumentTypeError("use seconds, or a number with s, m, h or d, such as 30d") from None
    if seconds < 0:
        raise argparse.ArgumentTypeError("can't be negative")
    return seconds


def parse_json(text: str):
    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        raise argparse.ArgumentTypeError(f"not valid JSON ({e}); quote strings like '\"yes\"'") from None


async def find_pending(rt: WorkflowRuntime, run_id: str, wanted: str | None, kind: str) -> dict:
    items = [i for i in await rt.approvals(run_id) if i["kind"] == kind]
    matches = [i for i in items if wanted is None or wanted in (i["id"], short(i["id"]))]
    if len(matches) == 1:
        return matches[0]  # type: ignore[no-any-return]
    if not items:
        sys.exit(f"Nothing is waiting for {'approval' if kind == 'approval' else 'an answer'} in run {run_id}.")
    print_pending(items)
    sys.exit(f"{'No match' if wanted else 'Several are waiting'}. Pass one of the ids above.")


def print_pending(items: list[dict]) -> None:
    for i in items:
        detail = f"{i['tool']} {json.dumps(i['input'])}" if i.get("tool") else i["name"]
        reason = f"  {i['reason']}" if i.get("reason") else ""
        print(f"{i['run_id']}  {short(i['id'])}  {i['kind']:<8}  {i.get('agent', '-')}: {detail}{reason}")


async def run_worker(rt: WorkflowRuntime, concurrency: int) -> None:
    task = asyncio.create_task(rt.work(concurrency=concurrency))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, task.cancel)
        except NotImplementedError:  # Windows
            pass
    print(f"Worker ready: {', '.join(rt.workflows) or 'no workflows'} (Ctrl+C to stop)", flush=True)
    await asyncio.gather(task, return_exceptions=True)


async def command(args) -> int:
    rt = load_app(args.app) if args.command in ("worker", "start") else open_runtime(args.db or default_url())
    try:
        if args.command == "worker":
            await run_worker(rt, args.concurrency)
        elif args.command == "start":
            if not await rt.start(args.workflow, args.run_id, args.input, timeout=args.timeout):
                sys.exit(f"Run {args.run_id} already exists.")
            print(f"Queued {args.run_id}")
        elif args.command == "runs":
            rows = await rt.list(args.status, args.limit)
            if args.json:
                print(json.dumps(rows))
            for r in [] if args.json else rows:
                print(f"{r['id']}  {r['status']:<10}  {r['workflow']}{'  ' + r['error'] if r['error'] else ''}")
        elif args.command == "show":
            record = await rt.status(args.run_id)
            if not record:
                sys.exit(f"No run {args.run_id}.")
            print(json.dumps(record, indent=2))
        elif args.command == "approvals":
            items = await rt.approvals(args.run_id)
            print(json.dumps(items)) if args.json else print_pending(items)
        elif args.command in ("approve", "reject"):
            item = await find_pending(rt, args.run_id, args.id, "approval")
            answer = rt.approve if args.command == "approve" else rt.reject
            if not await answer(args.run_id, item["id"], by=args.by, comment=args.comment):
                sys.exit("Someone else already answered.")
            print(
                f"{args.command.capitalize()}{'d' if args.command == 'approve' else 'ed'}: "
                f"{item['tool']} {json.dumps(item['input'])}"
            )
        elif args.command == "respond":
            item = await find_pending(rt, args.run_id, args.id, "input")
            if not await rt.respond(args.run_id, item["id"], args.value):
                sys.exit("Someone else already answered.")
            print("Answered")
        elif args.command == "signal":
            if not await rt.status(args.run_id):
                sys.exit(f"No run {args.run_id}.")
            if not await rt.signal(args.run_id, args.name, args.value):
                sys.exit("That signal was already sent.")
            print("Sent")
        elif args.command == "retry":
            if not await rt.retry(args.run_id, timeout=args.timeout):
                sys.exit("Only failed, timed-out or cancelled runs can be retried.")
            print(f"Queued {args.run_id}")
        elif args.command == "cancel":
            if not await rt.cancel(args.run_id):
                sys.exit("That run doesn't exist or has already finished.")
            print(f"Cancelled {args.run_id}")
        elif args.command == "prune":
            total = 0
            while deleted := await rt.prune(args.older_than, statuses=args.status or FINISHED):
                total += deleted
            print(f"Deleted {total} run{'' if total == 1 else 's'}")
    finally:
        await rt.store.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="strands-workflow", description="Durable workflows for Strands agents.")
    parser.add_argument(
        "--db",
        help="database URL for commands that don't load an app (default: $STRANDS_WORKFLOW_DB, else sqlite:///runs.db)",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    def add(name, help, *positional):
        p = commands.add_parser(name, help=help)
        for arg in positional:
            p.add_argument(arg)
        return p

    add("worker", "run workflows from an app file", "app").add_argument("--concurrency", type=int, default=4)
    p = add("start", "queue a run", "app", "workflow", "run_id")
    p.add_argument("--input", type=parse_json, help="JSON")
    p.add_argument("--timeout", type=float, default=3600, help="seconds of work; time spent waiting doesn't count")
    p = add("runs", "list runs, newest first")
    p.add_argument(
        "--status", choices=["pending", "running", "waiting", "completed", "failed", "timed_out", "cancelled"]
    )
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--json", action="store_true")
    add("show", "show one run", "run_id")
    p = add("approvals", "list what is waiting on a person")
    p.add_argument("run_id", nargs="?")
    p.add_argument("--json", action="store_true")
    for name in ("approve", "reject"):
        p = add(name, f"{name} a tool call", "run_id")
        p.add_argument("id", nargs="?", help="needed only if several are waiting")
        p.add_argument("--comment")
        p.add_argument("--by", default=getpass.getuser())
    p = add("respond", "answer a tool's question", "run_id", "id")
    p.add_argument("value", type=parse_json, help="JSON")
    p = add("signal", "deliver a value to run.wait_for(name)", "run_id", "name")
    p.add_argument("value", type=parse_json, help="JSON")
    p = add("retry", "retry from the saved steps", "run_id")
    p.add_argument("--timeout", type=float, default=3600)
    add("cancel", "stop a run", "run_id")
    p = add("prune", "delete finished runs and everything saved for them")
    p.add_argument("--older-than", type=parse_age, required=True, help="such as 30d: runs that ended before then")
    p.add_argument("--status", action="append", choices=FINISHED, help="only these (repeatable; default: all finished)")
    return parser


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    sys.exit(asyncio.run(command(build_parser().parse_args())))


if __name__ == "__main__":
    main()
