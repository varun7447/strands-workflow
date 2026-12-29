import sqlite3

import pytest

from strands_workflow import SQLiteStore
from strands_workflow.stores import MIGRATIONS, SCHEMA

OLD_SCHEMA = SCHEMA.rsplit(";", 1)[0]  # 0.1.0 had every table except workflow_schema


def make_old_database(path):
    db = sqlite3.connect(path)
    db.executescript(OLD_SCHEMA)
    db.execute(
        "INSERT INTO workflow_runs (id, workflow, version, input, status, waiting_for, created_at, deadline)"
        " VALUES ('parked', 'w', 'v', 'null', 'waiting', 'approve', 0, 1)"
    )
    db.commit()
    db.close()


def columns(path):
    db = sqlite3.connect(path)
    try:
        return {row[1] for row in db.execute("PRAGMA table_info(workflow_runs)")}
    finally:
        db.close()


def version(path):
    db = sqlite3.connect(path)
    try:
        return db.execute("SELECT version FROM workflow_schema").fetchall()
    finally:
        db.close()


def test_new_database_is_at_the_latest_version(tmp_path):
    path = str(tmp_path / "runs.db")
    SQLiteStore(path)
    assert version(path) == [(len(MIGRATIONS),)] and "parked_at" in columns(path)


async def test_database_from_0_1_0_is_upgraded_and_keeps_its_runs(tmp_path):
    path = str(tmp_path / "runs.db")
    make_old_database(path)
    store = SQLiteStore(path)
    assert version(path) == [(len(MIGRATIONS),)]
    run = await store.get_run("parked")
    assert run["status"] == "waiting" and run["parked_at"] is not None


def test_opening_twice_migrates_once(tmp_path):
    path = str(tmp_path / "runs.db")
    make_old_database(path)
    SQLiteStore(path)
    SQLiteStore(path)
    assert version(path) == [(len(MIGRATIONS),)]


def test_database_from_a_newer_version_is_refused(tmp_path):
    path = str(tmp_path / "runs.db")
    SQLiteStore(path)
    db = sqlite3.connect(path)
    db.execute("UPDATE workflow_schema SET version = ?", (len(MIGRATIONS) + 1,))
    db.commit()
    db.close()
    with pytest.raises(RuntimeError, match="newer than this strands-workflow"):
        SQLiteStore(path)
