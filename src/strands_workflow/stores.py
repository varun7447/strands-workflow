"""Run storage. SQLite and Postgres share the same SQL; only the connection and locking differ."""

import asyncio
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Protocol

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_runs (
    id TEXT PRIMARY KEY,
    workflow TEXT NOT NULL,
    version TEXT NOT NULL,
    input TEXT NOT NULL,
    status TEXT NOT NULL,
    waiting_for TEXT,
    wake_at DOUBLE PRECISION,
    result TEXT,
    error TEXT,
    owner TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at DOUBLE PRECISION NOT NULL,
    deadline DOUBLE PRECISION NOT NULL,
    lease_until DOUBLE PRECISION NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS workflow_runs_claim ON workflow_runs (status, created_at);
CREATE TABLE IF NOT EXISTS workflow_steps (
    run_id TEXT NOT NULL REFERENCES workflow_runs (id),
    name TEXT NOT NULL,
    result TEXT NOT NULL,
    saved_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (run_id, name)
);
CREATE TABLE IF NOT EXISTS workflow_signals (
    run_id TEXT NOT NULL REFERENCES workflow_runs (id),
    name TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (run_id, name)
);
CREATE TABLE IF NOT EXISTS workflow_interrupts (
    run_id TEXT NOT NULL REFERENCES workflow_runs (id),
    id TEXT NOT NULL,
    detail TEXT NOT NULL,
    PRIMARY KEY (run_id, id)
);
CREATE TABLE IF NOT EXISTS workflow_schema (version INTEGER NOT NULL)
"""

# Applied in order, once each, inside the same locked transaction as SCHEMA. Never edit or reorder an entry.
MIGRATIONS = [
    "ALTER TABLE workflow_runs ADD COLUMN parked_at DOUBLE PRECISION",
    "UPDATE workflow_runs SET parked_at = {now} WHERE status = 'waiting'",
    "ALTER TABLE workflow_signals ADD COLUMN sent_at DOUBLE PRECISION",
    """CREATE TABLE workflow_waits (
        run_id TEXT NOT NULL REFERENCES workflow_runs (id),
        name TEXT NOT NULL,
        PRIMARY KEY (run_id, name)
    )""",
    "ALTER TABLE workflow_runs ADD COLUMN finished_at DOUBLE PRECISION",
]

FINISHED = ("completed", "failed", "timed_out", "cancelled")


class RunStore(Protocol):
    """Implement this to support another database."""

    async def create_run(self, run_id: str, workflow: str, version: str, input: Any, timeout: float) -> bool: ...
    async def claim_next_run(self, owner: str, version: str, workflows: Iterable[str], lease: float) -> dict | None: ...
    async def renew_lease(self, run_id: str, owner: str, lease: float) -> bool: ...
    async def load_step(self, run_id: str, name: str) -> tuple[bool, Any]: ...
    async def save_step(self, run_id: str, owner: str, name: str, result: Any) -> bool: ...
    async def finish_run(
        self,
        run_id: str,
        owner: str,
        status: str,
        result: Any = None,
        error: str | None = None,
        waiting_for: str | None = None,
        interrupts: Iterable[dict] = (),
        wake_at: float | None = None,
        waiting_names: Iterable[str] = (),
    ) -> bool: ...
    async def pending_interrupts(self, run_id: str | None = None) -> list[dict]: ...
    async def retry_run(self, run_id: str, timeout: float) -> bool: ...
    async def cancel_run(self, run_id: str) -> bool: ...
    async def signal(self, run_id: str, name: str, value: Any) -> bool: ...
    async def load_signal(self, run_id: str, name: str) -> tuple[bool, Any]: ...
    async def load_signals(self, run_id: str, names: Iterable[str]) -> list[tuple[str, Any]]: ...
    async def prune(self, older_than: float, statuses: Iterable[str], limit: int) -> int: ...
    async def get_run(self, run_id: str) -> dict | None: ...
    async def list_runs(self, status: str | None = None, limit: int = 100) -> list[dict]: ...
    async def close(self) -> None: ...
    async def now(self) -> float: ...


def open_store(url: str) -> "SQLStore":
    """sqlite:///runs.db (relative), sqlite:////var/runs.db (absolute), or postgresql://user:pw@host/db"""
    if url.startswith("sqlite:///") and len(url) > len("sqlite:///"):
        return SQLiteStore(url.removeprefix("sqlite:///"))
    if url.startswith(("postgresql://", "postgres://")):
        return PostgresStore(url)
    raise ValueError("Use sqlite:///path/to/file.db or postgresql://user:password@host/database")


class SQLStore:
    NOW: str  # SQL for the database clock, so workers never compare their own clocks
    LOCK = ""  # row lock
    SKIP = ""  # row lock that skips rows other workers hold

    def _tx(self):
        """Context manager yielding run(sql, params) -> list[dict] inside one transaction."""
        raise NotImplementedError

    async def _do(self, fn):
        def work():
            with self._tx() as run:
                return fn(run)

        return await asyncio.to_thread(work)

    def _create(self, run):
        """Create the tables, then bring them up to date. Callers hold a lock, so workers may start together."""
        for statement in SCHEMA.split(";"):
            run(statement, ())
        rows = run("SELECT version FROM workflow_schema", ())
        if not rows:
            run("INSERT INTO workflow_schema (version) VALUES (0)", ())
        current = rows[0]["version"] if rows else 0
        if current > len(MIGRATIONS):
            raise RuntimeError(
                f"The database is at schema version {current}, newer than this strands-workflow knows "
                f"({len(MIGRATIONS)}). Upgrade strands-workflow."
            )
        for version, sql in enumerate(MIGRATIONS[current:], start=current + 1):
            run(sql.format(now=self.NOW), ())
            run("UPDATE workflow_schema SET version = ?", (version,))

    async def now(self):
        """The database clock, which every worker shares."""
        return (await self._one(f"SELECT {self.NOW} AS now", ()))["now"]

    async def _one(self, sql, params):
        rows = await self._do(lambda run: run(sql, params))
        return rows[0] if rows else None

    async def create_run(self, run_id, workflow, version, input, timeout):
        return (
            await self._one(
                f"""INSERT INTO workflow_runs (id, workflow, version, input, status, created_at, deadline)
                VALUES (?, ?, ?, ?, 'pending', {self.NOW}, {self.NOW} + ?)
                ON CONFLICT DO NOTHING RETURNING id""",
                (run_id, workflow, version, json.dumps(input), timeout),
            )
            is not None
        )

    async def claim_next_run(self, owner, version, workflows, lease):
        names = list(workflows)
        if not names:
            return None
        marks = ", ".join("?" for _ in names)
        row = await self._one(
            f"""UPDATE workflow_runs SET
                    attempts = attempts + CASE WHEN status = 'running' THEN 1 ELSE 0 END,
                    deadline = deadline + CASE WHEN status = 'waiting' THEN {self.NOW} - COALESCE(parked_at, {self.NOW})
                        ELSE 0 END,
                    status = 'running', waiting_for = NULL, wake_at = NULL, parked_at = NULL, owner = ?,
                    lease_until = {self.NOW} + ?
                WHERE id = (
                    SELECT r.id FROM workflow_runs r
                    WHERE r.version = ? AND r.workflow IN ({marks}) AND (
                        r.status = 'pending'
                        OR (r.status = 'running' AND r.lease_until < {self.NOW})
                        OR (r.status = 'waiting' AND (r.wake_at <= {self.NOW} OR (EXISTS (
                            SELECT 1 FROM workflow_signals s WHERE s.run_id = r.id AND s.name = r.waiting_for)
                            -- with several approvals open, wake only once every one of them is answered
                            AND NOT EXISTS (SELECT 1 FROM workflow_interrupts i WHERE i.run_id = r.id AND NOT EXISTS (
                                SELECT 1 FROM workflow_signals s WHERE s.run_id = i.run_id AND s.name = i.id)))
                            OR EXISTS (SELECT 1 FROM workflow_waits w JOIN workflow_signals s
                                ON s.run_id = w.run_id AND s.name = w.name WHERE w.run_id = r.id)))
                    )
                    ORDER BY r.created_at LIMIT 1 {self.SKIP}
                )
                RETURNING *, deadline - {self.NOW} AS seconds_left""",
            (owner, lease, version, *names),
        )
        return self._decode(row)

    async def renew_lease(self, run_id, owner, lease):
        return (
            await self._one(
                f"""UPDATE workflow_runs SET lease_until = {self.NOW} + ?
                WHERE id = ? AND owner = ? AND status = 'running' RETURNING id""",
                (lease, run_id, owner),
            )
            is not None
        )

    async def load_step(self, run_id, name):
        row = await self._one("SELECT result FROM workflow_steps WHERE run_id = ? AND name = ?", (run_id, name))
        return (True, json.loads(row["result"])) if row else (False, None)

    async def save_step(self, run_id, owner, name, result):
        """Check ownership and save in one transaction, so a replaced worker can never write."""
        data = json.dumps(result)

        def work(run):
            if not run(
                f"SELECT id FROM workflow_runs WHERE id = ? AND owner = ? AND status = 'running' {self.LOCK}",
                (run_id, owner),
            ):
                return False
            run(
                f"INSERT INTO workflow_steps (run_id, name, result, saved_at) VALUES (?, ?, ?, {self.NOW})",
                (run_id, name, data),
            )
            return True

        return await self._do(work)

    async def finish_run(
        self,
        run_id,
        owner,
        status,
        result=None,
        error=None,
        waiting_for=None,
        interrupts=(),
        wake_at=None,
        waiting_names=(),
    ):
        def work(run):
            if not run(
                f"""UPDATE workflow_runs
                   SET status = ?, result = ?, error = ?, waiting_for = ?, wake_at = ?, owner = NULL, lease_until = 0,
                       parked_at = CASE WHEN ? = 'waiting' THEN {self.NOW} END,
                       finished_at = CASE WHEN ? IN ('completed', 'failed', 'timed_out') THEN {self.NOW} END
                   WHERE id = ? AND owner = ? AND status = 'running' RETURNING id""",
                (status, json.dumps(result), error, waiting_for, wake_at, status, status, run_id, owner),
            ):
                return False
            run("DELETE FROM workflow_waits WHERE run_id = ?", (run_id,))
            for name in waiting_names:
                run("INSERT INTO workflow_waits (run_id, name) VALUES (?, ?) ON CONFLICT DO NOTHING", (run_id, name))
            for item in interrupts:
                run(
                    "INSERT INTO workflow_interrupts (run_id, id, detail) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                    (run_id, item["id"], json.dumps(item)),
                )
            return True

        return await self._do(work)

    async def pending_interrupts(self, run_id=None):
        """Unanswered interrupts of runs that are waiting."""
        where, params = ("AND i.run_id = ?", (run_id,)) if run_id else ("", ())
        rows = await self._do(
            lambda run: run(
                f"""SELECT i.run_id, i.detail FROM workflow_interrupts i JOIN workflow_runs r ON r.id = i.run_id
                    WHERE r.status = 'waiting' {where} AND NOT EXISTS (
                        SELECT 1 FROM workflow_signals s WHERE s.run_id = i.run_id AND s.name = i.id)
                    ORDER BY r.created_at, i.run_id, i.id""",
                params,
            )
        )
        return [{"run_id": r["run_id"], **json.loads(r["detail"])} for r in rows]

    async def retry_run(self, run_id, timeout):
        return (
            await self._one(
                f"""UPDATE workflow_runs SET status = 'pending', error = NULL, attempts = 0, deadline = {self.NOW} + ?,
                    parked_at = NULL, finished_at = NULL
                WHERE id = ? AND status IN ('failed', 'timed_out', 'cancelled') RETURNING id""",
                (timeout, run_id),
            )
            is not None
        )

    async def cancel_run(self, run_id):
        return (
            await self._one(
                f"""UPDATE workflow_runs
               SET status = 'cancelled', waiting_for = NULL, wake_at = NULL, owner = NULL, lease_until = 0,
                   finished_at = {self.NOW}
               WHERE id = ? AND status IN ('pending', 'running', 'waiting') RETURNING id""",
                (run_id,),
            )
            is not None
        )

    async def signal(self, run_id, name, value):
        return (
            await self._one(
                f"INSERT INTO workflow_signals (run_id, name, value, sent_at) VALUES (?, ?, ?, {self.NOW}) "
                "ON CONFLICT DO NOTHING RETURNING name",
                (run_id, name, json.dumps(value)),
            )
            is not None
        )

    async def load_signal(self, run_id, name):
        row = await self._one("SELECT value FROM workflow_signals WHERE run_id = ? AND name = ?", (run_id, name))
        return (True, json.loads(row["value"])) if row else (False, None)

    async def load_signals(self, run_id, names):
        """The signals among names that have arrived, earliest first."""
        names = list(names)
        marks = ", ".join("?" for _ in names)
        rows = await self._do(
            lambda run: run(
                f"""SELECT name, value FROM workflow_signals WHERE run_id = ? AND name IN ({marks})
                    ORDER BY COALESCE(sent_at, 0), name""",
                (run_id, *names),
            )
        )
        return [(r["name"], json.loads(r["value"])) for r in rows]

    async def prune(self, older_than, statuses, limit):
        """Delete up to limit finished runs, with everything saved for them. Returns how many were deleted."""
        statuses = list(statuses)
        if not statuses or set(statuses) - set(FINISHED):
            raise ValueError(f"statuses must be some of {FINISHED}")
        marks = ", ".join("?" for _ in statuses)

        def work(run):
            ids = [
                r["id"]
                for r in run(
                    f"""SELECT id FROM workflow_runs WHERE status IN ({marks})
                        AND COALESCE(finished_at, created_at) < {self.NOW} - ?
                        ORDER BY created_at LIMIT ? {self.LOCK}""",
                    (*statuses, older_than, limit),
                )
            ]
            if ids:
                chosen = ", ".join("?" for _ in ids)
                for table in ("workflow_steps", "workflow_signals", "workflow_interrupts", "workflow_waits"):
                    run(f"DELETE FROM {table} WHERE run_id IN ({chosen})", tuple(ids))
                run(f"DELETE FROM workflow_runs WHERE id IN ({chosen})", tuple(ids))
            return len(ids)

        return await self._do(work)

    async def get_run(self, run_id):
        return self._decode(await self._one("SELECT * FROM workflow_runs WHERE id = ?", (run_id,)))

    async def list_runs(self, status=None, limit=100):
        where, params = ("WHERE status = ?", (status, limit)) if status else ("", (limit,))
        rows = await self._do(
            lambda run: run(f"SELECT * FROM workflow_runs {where} ORDER BY created_at DESC LIMIT ?", params)
        )
        return [self._decode(r) for r in rows]

    async def close(self):
        pass

    @staticmethod
    def _decode(row):
        if row:
            row["input"] = json.loads(row["input"])
            row["result"] = json.loads(row["result"]) if row["result"] else None
        return row


class SQLiteStore(SQLStore):
    """One machine, any number of processes. Keep the file on a local disk, not a network share."""

    NOW = "((julianday('now') - 2440587.5) * 86400.0)"

    def __init__(self, path: str):
        if sqlite3.sqlite_version_info < (3, 35):
            raise RuntimeError("SQLite 3.35 or newer is required")
        if path == ":memory:":
            raise ValueError("An in-memory database cannot survive a crash; use a file path")
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self._tx() as run:
            self._create(run)

    @contextmanager
    def _tx(self):
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE")  # take the write lock up front, so read-then-write is atomic
            try:
                yield lambda sql, params: [dict(r) for r in db.execute(sql, params).fetchall()]
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
        finally:
            db.close()


class PostgresStore(SQLStore):
    """Any number of machines."""

    NOW = "EXTRACT(EPOCH FROM clock_timestamp())::double precision"
    LOCK = "FOR UPDATE"
    SKIP = "FOR UPDATE SKIP LOCKED"

    def __init__(self, url: str, pool_size: int = 5):
        try:
            from psycopg.rows import dict_row
            from psycopg_pool import ConnectionPool
        except ImportError as e:
            raise ImportError('Postgres support needs: pip install "strands-workflow[postgres]"') from e
        self.pool = ConnectionPool(
            url,
            min_size=1,
            max_size=pool_size,
            kwargs={"row_factory": dict_row},
            check=ConnectionPool.check_connection,
            open=True,
        )
        try:
            self.pool.wait(timeout=10)
            with self._tx() as run:
                run("SELECT pg_advisory_xact_lock(727261)", ())  # workers may start together
                self._create(run)
        except BaseException:
            self.pool.close()
            raise

    @contextmanager
    def _tx(self):
        with self.pool.connection() as db:

            def run(sql, params):
                cur = db.execute(sql.replace("?", "%s"), params)
                return cur.fetchall() if cur.description else []

            yield run

    async def close(self):
        await asyncio.to_thread(self.pool.close)
